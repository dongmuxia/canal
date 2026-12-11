package com.alibaba.otter.canal.client.adapter.es.core.service;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.alibaba.druid.pool.DruidDataSource;
import com.alibaba.otter.canal.client.adapter.es.core.config.ESSyncConfig;
import com.alibaba.otter.canal.client.adapter.es.core.config.ESSyncConfig.ESMapping;
import com.alibaba.otter.canal.client.adapter.es.core.config.IncrementalMapping;
import com.alibaba.otter.canal.client.adapter.es.core.config.SqlParser;
import com.alibaba.otter.canal.client.adapter.es.core.support.ESTemplate;
import com.alibaba.otter.canal.client.adapter.support.DatasourceConfig;
import com.alibaba.otter.canal.client.adapter.support.Dml;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * 通过真实 JDBC 查询与可注入失败的 ES 写入验证批次顺序、重放和主键边界
 *
 * @author Codex 2026-12-10
 */
public class IncrementalSyncBatchTest {

    private static final String MAPPING_SQL = "SELECT CONCAT(m.id, '_', c.code) AS docid, m.id AS owner_key,"
        + " c.owner_id, c.code FROM orders m LEFT JOIN codes c ON c.owner_id=m.id";
    private static final int KEY_VALUE_WIDTH = 2;
    private static final int FIRST_FIELD_COLUMN = 2;
    private static final String SEARCH_FAILURE = "search";
    private static final String DELETE_FAILURE = "delete";
    private static final String WRITE_FAILURE = "write";

    private final String sourceKey = UUID.randomUUID().toString();
    private final DruidDataSource source = new DruidDataSource();
    private final RecordingIndex index = new RecordingIndex();
    private final ESTemplate template = (ESTemplate) Proxy.newProxyInstance(ESTemplate.class.getClassLoader(),
        new Class<?>[] {ESTemplate.class}, index);
    private String database;
    private ESSyncConfig config;

    /**
     * 为每个用例建立独立的数据源和两个文档 ID
     *
     * @throws SQLException 测试表或元数据创建失败
     */
    @Before
    public void setUp() throws SQLException {
        source.setUrl("jdbc:h2:mem:" + sourceKey + ";MODE=MySQL;DATABASE_TO_UPPER=FALSE");
        source.setUsername("sa");
        DatasourceConfig.DATA_SOURCES.put(sourceKey, source);
        try (Connection connection = source.getConnection()) {
            database = connection.getCatalog();
        }
        sql("CREATE TABLE orders(id INT PRIMARY KEY)", "CREATE TABLE codes(id INT PRIMARY KEY, owner_id INT, code VARCHAR(10))",
            "INSERT INTO orders VALUES(1),(2)", "INSERT INTO codes VALUES(10,1,'A'),(11,1,'B'),(12,2,'X')");
        config = mapping(MAPPING_SQL);
        sync(change("codes", "INSERT", row("owner_id", 1), null));
        sync(change("codes", "INSERT", row("owner_id", 2), null));
    }

    /**
     * 释放本用例独占的连接池和数据源注册
     */
    @After
    public void tearDown() {
        DatasourceConfig.DATA_SOURCES.remove(sourceKey);
        source.close();
    }

    /**
     * 验证 SQL NULL 行不删除同组有效文档，跨批连续改名后只保留最终 ID
     *
     * @throws SQLException 修改测试数据失败
     */
    @Test
    public void shouldRemoveOnlyObsoleteIdsAcrossBatches() throws SQLException {
        // H2 的 CONCAT 会忽略 NULL，显式 CASE 使本例具有 MySQL 的 NULL 语义
        config = mapping(MAPPING_SQL.replace("CONCAT(m.id, '_', c.code)",
            "CASE WHEN c.code IS NULL THEN NULL ELSE CONCAT(m.id, '_', c.code) END"));
        sql("UPDATE codes SET code=NULL WHERE id=10");
        sync(change("codes", "UPDATE", row("owner_id", 1), row("code", "A")));
        Assert.assertEquals(Arrays.asList("1_B", "2_X"), new ArrayList<>(index.documents.keySet()));
        sql("UPDATE codes SET code='C' WHERE id=11");
        sync(change("codes", "UPDATE", row("owner_id", 1), row("code", "B")));
        Assert.assertFalse(index.documents.containsKey("1_B"));
        Assert.assertTrue(index.documents.containsKey("1_C"));
    }

    /**
     * 验证分页失败和 SQL 失败都不会触发写入或清理
     *
     * @throws SQLException 注入数据库错误失败
     */
    @Test
    public void shouldNotDeleteOnIncompleteReads() throws SQLException {
        Dml event = change("orders", "DELETE", row("id", 1), null);
        sql("DELETE FROM orders WHERE id=1");
        index.failure = SEARCH_FAILURE;
        expectFailure(event);
        Assert.assertTrue(index.documents.containsKey("1_A"));
        index.failure = "";
        sql("DROP TABLE codes");
        expectFailure(event);
        Assert.assertTrue(index.documents.containsKey("1_B"));
    }

    /**
     * 模拟必要写入部分成功和删旧前中断，再次投递时修复全部差异
     *
     * @throws SQLException 修改源记录失败
     */
    @Test
    public void shouldKeepOldIdsUntilEveryWriteSucceeds() throws SQLException {
        sql("UPDATE codes SET code='C' WHERE id=10", "UPDATE codes SET code='D' WHERE id=11");
        Dml event = change("codes", "UPDATE", row("owner_id", 1), row("code", "A"));
        index.failure = WRITE_FAILURE;
        expectFailure(event);
        Assert.assertTrue(index.documents.containsKey("1_A"));
        Assert.assertTrue(index.documents.containsKey("1_B"));
        index.failure = DELETE_FAILURE;
        expectFailure(event);
        Assert.assertTrue(index.documents.containsKey("1_C"));
        Assert.assertTrue(index.documents.containsKey("1_D"));
        // 新服务只依赖 MySQL 和 ES，重复投递两次也得到相同终态
        index.failure = "";
        sync(event);
        sync(event);
        Assert.assertEquals(3, index.documents.size());
        Assert.assertFalse(index.documents.containsKey("1_A"));
        Assert.assertFalse(index.documents.containsKey("1_B"));
    }

    /**
     * 检查复合主键元组边界，同时覆盖聚合结果连接键使用别名的情形
     *
     * @throws SQLException 创建复合主键表失败
     */
    @Test
    public void shouldKeepCompositeTuplesAndAliasesIntact() throws SQLException {
        sql("CREATE TABLE pairs(tenant INT, num INT, PRIMARY KEY(tenant,num))",
            "CREATE TABLE lines(t INT, n INT, v INT)",
            "INSERT INTO pairs VALUES(1,1),(1,2),(2,1),(2,2)", "INSERT INTO lines VALUES(1,2,4),(2,1,8)");
        config = mapping("SELECT CONCAT(p.tenant,'_',p.num) AS docid,p.tenant AS owner_a,p.num AS owner_b,g.total"
            + " FROM pairs p LEFT JOIN (SELECT t AS t1,n AS n1,SUM(v) AS total FROM lines GROUP BY t,n) g"
            + " ON g.t1=p.tenant AND g.n1=p.num");
        index.documents.clear();
        Dml event = change("lines", "UPDATE", row("t", 2, "n", 1), row("t", 1, "n", 2));
        sync(event);
        Assert.assertEquals(2, index.documents.size());
        Assert.assertTrue(index.documents.containsKey("1_2"));
        Assert.assertTrue(index.documents.containsKey("2_1"));
    }

    /**
     * 验证带引号的字符串主键、大小写不同的事件列和原查询的 OR 条件
     *
     * @throws SQLException 创建测试表或修改主键失败
     */
    @Test
    public void shouldBindStringKeysAndKeepOriginalWhereClause() throws SQLException {
        sql("CREATE TABLE names(account VARCHAR(30) PRIMARY KEY, flag INT)",
            "INSERT INTO names VALUES('O''Neil',1),('keep',2),('hidden',0)");
        config = mapping("SELECT m.account AS docid,m.flag FROM names m WHERE m.flag=1 OR m.flag=2");
        index.documents.clear();
        index.failure = SEARCH_FAILURE;
        sync(change("names", "INSERT", row("ACCOUNT", "O'Neil"), null));
        Assert.assertEquals(Collections.singleton("O'Neil"), index.documents.keySet());
        sql("UPDATE names SET account='new' WHERE account='O''Neil'");
        sync(change("names", "UPDATE", row("account", "new"), row("ACCOUNT", "O'Neil")));
        Assert.assertEquals(Collections.singleton("new"), index.documents.keySet());
        sql("UPDATE names SET flag=0 WHERE account='new'");
        sync(change("names", "UPDATE", row("account", "new"), row("flag", 1)));
        Assert.assertTrue(index.documents.isEmpty());
    }

    /**
     * 主表直接投影的唯一业务列可以定位文档，无须单独投影物理主键
     *
     * @throws SQLException 创建测试表或改变业务键失败
     */
    @Test
    public void shouldKeepDirectBusinessIdMappings() throws SQLException {
        sql("CREATE TABLE bills(id INT PRIMARY KEY, ref VARCHAR(10) UNIQUE, code_id INT)",
            "INSERT INTO bills VALUES(1,'bill-A',10),(2,NULL,10)");
        config = mapping("SELECT ref AS docid,b.code_id,c.code FROM bills b LEFT JOIN codes c ON c.id=b.code_id");
        index.documents.clear();
        index.failure = SEARCH_FAILURE;
        sync(change("codes", "UPDATE", row("id", 10), row("code", "original")));
        Assert.assertEquals(Collections.singleton("bill-A"), index.documents.keySet());
        sql("UPDATE bills SET ref='bill-B' WHERE id=1");
        sync(change("bills", "UPDATE", row("id", 1, "ref", "bill-B"), row("ref", "bill-A")));
        Assert.assertEquals(Collections.singleton("bill-B"), index.documents.keySet());
    }

    /**
     * 验证同一直接 ID 采用升序结果中的最后一行，并在该行删除后写入剩余行
     *
     * @throws SQLException 创建映射或修改关联行失败
     */
    @Test
    public void shouldUseLastRowForDirectId() throws SQLException {
        config = mapping("SELECT m.id AS docid, c.id AS code_id, c.code FROM orders m"
            + " LEFT JOIN codes c ON c.owner_id=m.id ORDER BY c.id ASC");
        index.documents.clear();
        sync(change("orders", "INSERT", row("id", 1), null));
        Assert.assertEquals(row("code_id", 11, "code", "B"), index.documents.get("1"));

        // 普通字段为 NULL 时，该行仍提供完整的文档内容
        sql("UPDATE codes SET code=NULL WHERE id=11");
        sync(change("codes", "UPDATE", row("owner_id", 1), row("code", "B")));
        Assert.assertEquals(row("code_id", 11, "code", null), index.documents.get("1"));

        sql("DELETE FROM codes WHERE id=11");
        sync(change("codes", "DELETE", row("owner_id", 1), null));
        Assert.assertEquals(row("code_id", 10, "code", "A"), index.documents.get("1"));
    }

    /**
     * 验证同一拼接 ID 采用降序结果中的最后一行，并按主键清理已失效的文档
     *
     * @throws SQLException 创建映射失败
     */
    @Test
    public void shouldUseLastRowForDerivedId() throws SQLException {
        config = mapping(MAPPING_SQL.replace("CONCAT(m.id, '_', c.code)", "CONCAT(m.id, '_same')")
            + " ORDER BY c.id DESC");
        sync(change("orders", "INSERT", row("id", 1), null));
        Assert.assertEquals(row("owner_key", 1, "owner_id", 1, "code", "A"), index.documents.get("1_same"));
        Assert.assertEquals(2, index.documents.size());
        Assert.assertTrue(index.documents.containsKey("2_X"));
    }

    /**
     * 构建与线上映射相同的主键元数据
     *
     * @param query 原始映射 SQL
     * @return 可交给增量服务的映射
     */
    private ESSyncConfig mapping(String query) {
        ESMapping mapping = new ESMapping();
        mapping.setId("docid");
        mapping.setIndex("fixture");
        mapping.setSql(query);
        mapping.setSchemaItem(SqlParser.parse(query));
        mapping.getSchemaItem().setIncrementalMapping(new IncrementalMapping(mapping, source));
        ESSyncConfig result = new ESSyncConfig();
        result.setDataSourceKey(sourceKey);
        result.setEsMapping(mapping);
        return result;
    }

    /**
     * 顺序执行本用例的独立数据库操作
     *
     * @param statements 待执行的固定测试 SQL
     * @throws SQLException 测试数据库执行失败
     */
    private void sql(String... statements) throws SQLException {
        try (Connection connection = source.getConnection(); Statement statement = connection.createStatement()) {
            for (String query : statements) {
                statement.execute(query);
            }
        }
    }

    /**
     * 按行事件结构生成测试数据
     *
     * @param table 物理表
     * @param type 事件类型
     * @param data 完整行或包含所有定位列的行
     * @param old 变化列的原值
     * @return 仅含一行的事件
     */
    private Dml change(String table, String type, Map<String, Object> data, Map<String, Object> old) {
        Dml event = new Dml();
        event.setDatabase(database);
        event.setTable(table);
        event.setType(type);
        event.setData(Collections.singletonList(data));
        if (old != null) {
            event.setOld(Collections.singletonList(old));
        }
        return event;
    }

    /**
     * 将键值对组装为测试行
     *
     * @param values 交替出现的字段名和字段值
     * @return 保持字段顺序的行
     */
    private static Map<String, Object> row(Object... values) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int i = 0; i < values.length; i += KEY_VALUE_WIDTH) {
            result.put((String) values[i], values[i + 1]);
        }
        return result;
    }

    /**
     * 以新的服务实例消费事件以排除隐藏的跨批内存状态
     *
     * @param event 当前行事件
     */
    private void sync(Dml event) {
        new ESSyncService(template).sync(config, event);
    }

    /**
     * 断言错误上报给调用方
     *
     * @param event 应当处理失败的行事件
     */
    private void expectFailure(Dml event) {
        try {
            sync(event);
            Assert.fail("Expected incremental sync failure");
        } catch (IllegalStateException expected) {
            Assert.assertNotNull(expected.getMessage());
        }
    }

    /**
     * 仅模拟 ES 接口，主键定位和完整 SQL 查询均使用实际数据库
     */
    private static final class RecordingIndex implements InvocationHandler {

        private final Map<String, Map<String, Object>> documents = new LinkedHashMap<>();
        private final Map<String, Map<String, Object>> pending = new LinkedHashMap<>();
        private String failure = "";

        /**
         * 按测试指定的阶段注入失败并保留已经成功的部分结果
         *
         * @param proxy ES 接口代理
         * @param method 被调用的 ES 方法
         * @param args 方法实参
         * @return 对应 ES 方法的返回值，写入和提交返回 null
         * @throws SQLException 读取 JDBC 结果失败
         */
        @Override
        @SuppressWarnings("unchecked")
        public Object invoke(Object proxy, Method method, Object[] args) throws SQLException {
            switch (method.getName()) {
                case "getValFromData":
                    return ((Map<?, ?>) args[1]).get(args[3]);
                case "getESDataFromRS":
                    ResultSet rs = (ResultSet) args[1];
                    Map<String, Object> fields = (Map<String, Object>) args[2];
                    for (int i = FIRST_FIELD_COLUMN; i <= rs.getMetaData().getColumnCount(); i++) {
                        fields.put(rs.getMetaData().getColumnLabel(i), rs.getObject(i));
                    }
                    return rs.getObject(1);
                case "findDocumentIds":
                    if (SEARCH_FAILURE.equals(failure)) {
                        throw new IllegalStateException("injected incomplete search");
                    }
                    List<String> names = (List<String>) args[1];
                    List<List<Object>> keys = (List<List<Object>>) args[2];
                    Map<String, String> hits = new LinkedHashMap<>();
                    documents.forEach((id, doc) -> {
                        List<Object> tuple = new ArrayList<>();
                        names.forEach(name -> tuple.add(doc.get(name)));
                        if (keys.contains(tuple)) {
                            hits.put(id, null);
                        }
                    });
                    return hits;
                case "insert":
                    pending.put(args[1].toString(), (Map<String, Object>) args[2]);
                    return null;
                case "delete":
                    if (DELETE_FAILURE.equals(failure)) {
                        throw new IllegalStateException("injected interruption before delete");
                    }
                    documents.remove(args[1].toString());
                    return null;
                case "resetBulkRequestBuilder":
                    pending.clear();
                    return null;
                case "commit":
                    if (WRITE_FAILURE.equals(failure) && !pending.isEmpty()) {
                        String first = pending.keySet().iterator().next();
                        documents.put(first, pending.get(first));
                        pending.clear();
                        throw new IllegalStateException("injected partial bulk");
                    }
                    documents.putAll(pending);
                    pending.clear();
                    return null;
                default:
                    throw new AssertionError("Unexpected ES operation: " + method);
            }
        }
    }
}
