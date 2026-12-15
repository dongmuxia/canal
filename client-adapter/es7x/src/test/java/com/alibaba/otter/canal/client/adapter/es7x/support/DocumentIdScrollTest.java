package com.alibaba.otter.canal.client.adapter.es7x.support;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import com.alibaba.fastjson2.JSONObject;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.Assert;
import org.junit.Test;

/**
 * 使用 ES7 的 REST 响应检验滚动分页、快照完整性和游标释放
 *
 * @author Codex 2026-12-15
 */
public class DocumentIdScrollTest {

    private static final String INDEX = "orders";
    private static final int PAGE_SIZE = 2;

    /**
     * 续页收集满一页时继续读取，直到取得快照中全部文档及其路由
     *
     * @throws IOException 本地 REST 请求失败
     */
    @Test
    public void shouldContinueAfterEarlyTerminatedPage() throws IOException {
        Map<String, String> ids = read(page(5, false, "a", "b"), page(5, true, "c", "d"), page(5, false, "e"));
        Assert.assertEquals(Arrays.asList("a", "b", "c", "d", "e"), new ArrayList<>(ids.keySet()));
        Assert.assertEquals("route-e", ids.get("e"));
    }

    /**
     * 最后一页恰好填满时以首页精确总数结束滚动
     *
     * @throws IOException 本地 REST 请求失败
     */
    @Test
    public void shouldAcceptFullFinalPage() throws IOException {
        Assert.assertEquals(4, read(page(4, false, "a", "b"), page(4, true, "c", "d")).size());
    }

    /**
     * 首页提前终止或只给出命中数下界时拒绝使用该快照对账
     *
     * @throws IOException 本地 REST 请求失败
     */
    @Test
    public void shouldRequireExactFirstPage() throws IOException {
        assertRejected("terminatedEarly=true", page(1, true, "a"));
        JSONObject lowerBound = page(1, false, "a");
        lowerBound.getJSONObject("hits").getJSONObject("total").put("relation", "gte");
        assertRejected("Inexact document ID total", lowerBound);
    }

    /**
     * 超时或分片失败的续页即使补齐了数量也不能用于对账
     *
     * @throws IOException 本地 REST 请求失败
     */
    @Test
    public void shouldRejectPartialContinuation() throws IOException {
        JSONObject first = page(3, false, "a", "b");
        JSONObject timedOut = page(3, true, "c");
        timedOut.put("timed_out", true);
        assertRejected("timedOut=true", first, timedOut);

        JSONObject failed = page(3, false, "c");
        JSONObject reason = JSONObject.of("type", "exception", "reason", "shard failure");
        JSONObject shard = JSONObject.of("index", INDEX, "shard", 0, "node", "node", "reason", reason);
        failed.put("_shards", JSONObject.of("total", 1, "successful", 0, "failed", 1,
            "failures", Collections.singletonList(shard)));
        assertRejected("failedShards=1", first, failed);
    }

    /**
     * 续页重复的 ID 不能补足总数，空页或游标丢失时拒绝返回部分结果
     *
     * @throws IOException 本地 REST 请求失败
     */
    @Test
    public void shouldRejectUnfinishedScroll() throws IOException {
        JSONObject first = page(4, false, "a", "b");
        assertRejected("expected 4, read 3", first, page(4, true, "b", "c"), page(4, false));
        JSONObject noCursor = page(4, false, "c");
        noCursor.remove("_scroll_id");
        assertRejected("expected 4, read 3", first, noCursor);
    }

    /**
     * 构造包含文档 ID、路由及首轮命中计数的 ES7 搜索响应
     *
     * @param total 快照命中总数
     * @param terminatedEarly 当前页是否提前结束收集
     * @param ids 当前页的文档 ID
     * @return 可由 ES7 客户端解析的搜索响应
     */
    private JSONObject page(int total, boolean terminatedEarly, String... ids) {
        List<JSONObject> docs = new ArrayList<>();
        for (String id : ids) {
            docs.add(JSONObject.of("_index", INDEX, "_type", "_doc", "_id", id, "_routing", "route-" + id));
        }
        JSONObject hits = JSONObject.of("total", JSONObject.of("value", total, "relation", "eq"), "hits", docs);
        JSONObject shards = JSONObject.of("total", 1, "successful", 1, "failed", 0);
        JSONObject response = JSONObject.of("_scroll_id", "cursor", "took", 1, "timed_out", false,
            "_shards", shards, "hits", hits);
        response.put("terminated_early", terminatedEarly);
        return response;
    }

    /**
     * 验证分页失败时返回明确错误
     *
     * @param reason 异常中应包含的诊断信息
     * @param pages 按游标顺序返回的搜索页
     * @throws IOException 本地 REST 请求失败
     */
    private void assertRejected(String reason, JSONObject... pages) throws IOException {
        try {
            read(pages);
            Assert.fail("Expected an incomplete scroll to be rejected");
        } catch (IllegalStateException expected) {
            Assert.assertTrue(expected.getMessage(), expected.getMessage().contains(reason));
        }
    }

    /**
     * 通过适配器实际使用的 ES7 客户端读取本地测试响应并验证清理请求
     *
     * @param pages 按游标顺序返回的搜索页
     * @return 适配器返回的文档 ID 和路由
     * @throws IOException 本地 REST 请求失败
     */
    private Map<String, String> read(JSONObject... pages) throws IOException {
        Queue<JSONObject> pending = new ConcurrentLinkedQueue<>(Arrays.asList(pages));
        AtomicBoolean cleared = new AtomicBoolean();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        // 刷新和清理使用独立响应，搜索请求依次消费给定的页
        server.createContext("/", exchange -> {
            if (exchange.getRequestURI().getPath().endsWith("/_refresh")) {
                reply(exchange, "{\"_shards\":{\"total\":1,\"successful\":1,\"failed\":0}}");
            } else if ("DELETE".equals(exchange.getRequestMethod())) {
                cleared.set(true);
                reply(exchange, "{\"succeeded\":true,\"num_freed\":1}");
            } else {
                JSONObject page = pending.poll();
                if (page == null) {
                    exchange.sendResponseHeaders(400, -1);
                    exchange.close();
                } else {
                    reply(exchange, page.toJSONString());
                }
            }
        });
        server.start();
        try {
            String host = "http://127.0.0.1:" + server.getAddress().getPort();
            ESConnection connection = new ESConnection(new String[] {host}, Collections.emptyMap(),
                ESConnection.ESClientMode.REST);
            try (DocumentIdScroll scroll = new DocumentIdScroll(connection)) {
                return scroll.read(INDEX, Collections.singletonList("order_id"),
                    Collections.singletonList(Collections.singletonList("order")), PAGE_SIZE);
            } finally {
                connection.close();
            }
        } finally {
            server.stop(0);
            Assert.assertTrue("Scroll should release its cursor", cleared.get());
            Assert.assertTrue("Scroll should consume the supplied pages", pending.isEmpty());
        }
    }

    /**
     * 按 ES 客户端要求写出 UTF-8 JSON 响应并关闭交换
     *
     * @param exchange 当前 HTTP 请求
     * @param json 应答内容
     * @throws IOException 写入响应失败
     */
    private void reply(HttpExchange exchange, String json) throws IOException {
        byte[] body = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }
}
