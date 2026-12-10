package com.alibaba.otter.canal.client.adapter.es.core.config;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import javax.sql.DataSource;

import com.alibaba.druid.sql.SQLUtils;
import com.alibaba.otter.canal.client.adapter.es.core.config.ESSyncConfig.ESMapping;
import com.alibaba.otter.canal.client.adapter.es.core.config.SchemaItem.FieldItem;
import com.alibaba.otter.canal.client.adapter.es.core.config.SchemaItem.RelationFieldsPair;
import com.alibaba.otter.canal.client.adapter.es.core.config.SchemaItem.TableItem;

/**
 * 一份映射共用的主键、投影和连接元数据，随映射一起加载和替换
 *
 * @author Codex 2026-12-10
 */
public final class IncrementalMapping {

    private final List<String> mainColumns = new ArrayList<>();
    private final List<String> keyFields = new ArrayList<>();
    private final Map<TableItem, List<String>> eventColumns = new LinkedHashMap<>();
    private final Map<TableItem, List<String>> upstreamColumns = new LinkedHashMap<>();
    private final boolean directId;
    private final String catalog;

    /**
     * 解析主表定位列，按每个别名的 ON 条件生成反查列
     *
     * @param mapping 已解析的文档映射
     * @param source 映射使用的 MySQL 数据源
     */
    public IncrementalMapping(ESMapping mapping, DataSource source) {
        SchemaItem schema = mapping.getSchemaItem();
        TableItem main = schema.getMainTable();
        List<String> lookupColumns;
        // 直接投影的主表唯一列本身即可定位文档，表达式 ID 才需要独立的物理主键
        try (Connection connection = source.getConnection()) {
            catalog = connection.getCatalog();
            String column = directColumn(mapping, main, connection);
            directId = column != null;
            lookupColumns = directId ? Collections.singletonList(column) : readPrimaryKey(connection, main);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read column metadata for " + main.getTableName(), e);
        }

        // 关联表可能先收到事件，定位列不能取自该事件的 pkNames
        for (String key : lookupColumns) {
            mainColumns.add(qualified(main.getAlias() == null ? main.getTableName() : main.getAlias(), key));
            if (!directId) {
                keyFields.add(findProjection(mapping, main, key));
            }
        }
        eventColumns.put(main, lookupColumns);
        for (TableItem table : schema.getAliasTableItems().values()) {
            if (!table.isMain()) {
                addJoin(table);
            }
        }
    }

    /**
     * 识别直接投影的主表 ID 列，多表 SQL 的无限定列名通过数据库元数据确认归属
     *
     * @param mapping 文档映射
     * @param main 查询中的主表
     * @param connection 映射数据源的连接
     * @return 主表物理列名，表达式或从表投影返回 null
     * @throws SQLException 列元数据读取失败
     */
    private String directColumn(ESMapping mapping, TableItem main, Connection connection) throws SQLException {
        SchemaItem schema = mapping.getSchemaItem();
        FieldItem id = schema.getIdFieldItem(mapping);
        String name = id == null || id.getColumn() == null ? null : SQLUtils.normalize(id.getColumn().getColumnName());
        if (name == null || !projects(id, main, name)) {
            return null;
        }
        if (id.getOwner() != null || schema.getAliasTableItems().size() == 1) {
            return name;
        }
        // ON 两侧可能有不同的列名，不能把从表独有的无限定投影当作主表列
        String table = SQLUtils.normalize(main.getTableName());
        String database = main.getSchema() == null ? catalog : SQLUtils.normalize(main.getSchema());
        try (ResultSet columns = connection.getMetaData().getColumns(database, null, table, null)) {
            while (columns.next()) {
                if (table.equalsIgnoreCase(columns.getString("TABLE_NAME"))
                    && name.equalsIgnoreCase(columns.getString("COLUMN_NAME"))) {
                    return columns.getString("COLUMN_NAME");
                }
            }
        }
        return null;
    }

    /**
     * 按 JDBC 定义的列序读取主键，复合键始终按同一顺序传递
     *
     * @param connection 对应映射数据源的连接
     * @param table 映射中的主表
     * @return 完整的物理主键列名
     * @throws SQLException 数据库元数据读取失败
     */
    private List<String> readPrimaryKey(Connection connection, TableItem table) throws SQLException {
        Map<Integer, String> columns = new TreeMap<>();
        String database = table.getSchema() == null ? catalog : SQLUtils.normalize(table.getSchema());
        try (ResultSet keys = connection.getMetaData().getPrimaryKeys(database, null,
            SQLUtils.normalize(table.getTableName()))) {
            while (keys.next()) {
                columns.put(keys.getInt("KEY_SEQ"), keys.getString("COLUMN_NAME"));
            }
        }
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("No primary key for " + database + "." + table.getTableName());
        }
        return new ArrayList<>(columns.values());
    }

    /**
     * 判断投影是否直接来源于指定主表列
     *
     * @param field SELECT 中的投影
     * @param main 主表及其别名
     * @param key 数据库物理列名
     * @return 投影为该主表列且不含函数或运算时返回 true
     */
    private static boolean projects(FieldItem field, TableItem main, String key) {
        if (field == null || field.isMethod() || field.isBinaryOp() || field.getColumnItems().size() != 1) {
            return false;
        }
        String owner = SQLUtils.normalize(field.getOwner());
        String mainName = SQLUtils.normalize(main.getAlias() == null ? main.getTableName() : main.getAlias());
        return (owner == null || mainName.equalsIgnoreCase(owner))
            && key.equalsIgnoreCase(SQLUtils.normalize(field.getColumn().getColumnName()));
    }

    /**
     * 查找实际写入 ES 的独立主键投影，忽略文档 ID 和映射跳过的字段
     *
     * @param mapping 文档映射
     * @param main 主表
     * @param key 物理主键列名
     * @return 对应 ES 精确匹配字段的投影别名
     */
    private static String findProjection(ESMapping mapping, TableItem main, String key) {
        for (FieldItem field : mapping.getSchemaItem().getSelectFields().values()) {
            if (projects(field, main, key) && !field.getFieldName().equals(mapping.getId())
                && !mapping.getSkips().contains(field.getFieldName())) {
                return SQLUtils.normalize(field.getFieldName());
            }
        }
        throw new IllegalArgumentException("Document ID requires a separately indexed primary key column: " + key);
    }

    /**
     * 配对右表的 binlog 物理列与左侧 SQL 列，同时保留复合 ON 条件
     *
     * @param table 右侧普通表或单表聚合子查询
     */
    private void addJoin(TableItem table) {
        List<String> event = new ArrayList<>();
        List<String> upstream = new ArrayList<>();
        for (RelationFieldsPair pair : table.getRelationFields()) {
            FieldItem left = pair.getLeftFieldItem();
            FieldItem right = pair.getRightFieldItem();
            // ON 两边书写顺序可以颠倒，根据别名确定本次变更的一端
            if (table.getAlias().equalsIgnoreCase(left.getOwner())) {
                FieldItem other = right;
                right = left;
                left = other;
            }
            if (!table.getAlias().equalsIgnoreCase(right.getOwner()) || left.getOwner() == null
                || table.getAlias().equalsIgnoreCase(left.getOwner())) {
                throw new IllegalArgumentException("Expected an equality joining alias " + table.getAlias());
            }
            event.add(sourceColumn(table, right.getColumn().getColumnName()));
            upstream.add(qualified(left.getOwner(), left.getColumn().getColumnName()));
        }
        eventColumns.put(table, event);
        upstreamColumns.put(table, upstream);
    }

    /**
     * 将子查询向外暴露的连接键还原为 binlog 中的物理列名
     *
     * @param table 连接右侧的表
     * @param name ON 条件使用的列名
     * @return 变更行中的物理列名
     */
    private static String sourceColumn(TableItem table, String name) {
        if (!table.isSubQuery()) {
            return SQLUtils.normalize(name);
        }
        for (FieldItem field : table.getSubQueryFields()) {
            if (name.equalsIgnoreCase(field.getFieldName()) && !field.isMethod() && !field.isBinaryOp()
                && field.getColumnItems().size() == 1) {
                return SQLUtils.normalize(field.getColumn().getColumnName());
            }
        }
        throw new IllegalArgumentException("Expected a projected group key for " + table.getAlias() + "." + name);
    }

    /**
     * 对配置或数据库元数据中的两个标识符分别引用，行值始终另行绑定
     *
     * @param owner 表名或表别名
     * @param column 列名
     * @return MySQL 限定列名
     */
    private static String qualified(String owner, String column) {
        return "`" + SQLUtils.normalize(owner).replace("`", "``") + "`.`"
            + SQLUtils.normalize(column).replace("`", "``") + "`";
    }

    /**
     * 判断行事件与别名是否指向同一物理表
     *
     * @param table 当前检查的 SQL 表别名
     * @param database binlog 数据库名
     * @param name binlog 表名
     * @return 库名与表名均匹配时返回 true
     */
    public boolean matches(TableItem table, String database, String name) {
        String owner = table.getSchema() == null ? catalog : SQLUtils.normalize(table.getSchema());
        return owner.equalsIgnoreCase(database) && SQLUtils.normalize(table.getTableName()).equalsIgnoreCase(name);
    }

    /**
     * 获取主表 SQL 条件中的限定列
     *
     * @return 直接 ID 的限定列，或按主键顺序排列的限定列名
     */
    public List<String> getMainColumns() {
        return mainColumns;
    }

    /**
     * 获取可用于查找旧文档的 ES 字段
     *
     * @return 派生 ID 各主键分量的 ES 投影名，直接 ID 无需此投影
     */
    public List<String> getKeyFields() {
        return keyFields;
    }

    /**
     * 获取事件行中用于定位主记录的列
     *
     * @param table 收到变更的表别名
     * @return 主表的定位列或当前从表别名的连接列
     */
    public List<String> getEventColumns(TableItem table) {
        return eventColumns.get(table);
    }

    /**
     * 获取与事件行的连接列一一对应的上游列
     *
     * @param table 收到变更的从表别名
     * @return 左侧连接链中用于反查的限定列名
     */
    public List<String> getUpstreamColumns(TableItem table) {
        return upstreamColumns.get(table);
    }

    /**
     * 判断文档能否直接使用主表唯一列定位
     *
     * @return 文档 ID 直接投影主表列时返回 true
     */
    public boolean isDirectId() {
        return directId;
    }
}
