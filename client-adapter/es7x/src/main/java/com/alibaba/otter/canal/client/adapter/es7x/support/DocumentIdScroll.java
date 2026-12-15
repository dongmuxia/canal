package com.alibaba.otter.canal.client.adapter.es7x.support;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.action.admin.indices.refresh.RefreshRequest;
import org.elasticsearch.action.admin.indices.refresh.RefreshResponse;
import org.elasticsearch.action.search.ClearScrollRequest;
import org.elasticsearch.action.search.ClearScrollResponse;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchScrollRequest;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.unit.TimeValue;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.SortBuilders;

/**
 * 在同一搜索快照中分段读取全部文档 ID 和路由
 *
 * @author Codex 2026-12-10
 */
final class DocumentIdScroll implements AutoCloseable {

    private static final TimeValue KEEP_ALIVE = TimeValue.timeValueMinutes(1);
    private final ESConnection connection;
    private String scrollId;

    /**
     * 创建一次独立的滚动查询
     *
     * @param connection 映射使用的 ES 连接
     */
    DocumentIdScroll(ESConnection connection) {
        this.connection = connection;
    }

    /**
     * 使前批写入可搜索，按完整主键读取全部命中后才交给增量对账
     *
     * @param index 目标索引
     * @param fields 可精确匹配的主键字段
     * @param keys 各主键字段对应的元组
     * @param pageSize 每页最多返回的命中数
     * @return 文档 ID 与路由值的完整集合
     * @throws IOException ES 客户端通信失败
     */
    Map<String, String> read(String index, List<String> fields, List<List<Object>> keys,
                             int pageSize) throws IOException {
        // 按一批主键刷新一次，重启后也能找到前次已写入但尚未自动刷新的中间 ID
        RefreshRequest refresh = new RefreshRequest(index);
        RefreshResponse visible = transport() ? connection.getTransportClient().admin().indices().refresh(refresh).actionGet()
            : connection.getRestHighLevelClient().indices().refresh(refresh, RequestOptions.DEFAULT);
        if (visible.getFailedShards() != 0) {
            throw new IllegalStateException("Incomplete refresh of " + index);
        }

        // 每个 should 子句表示一个完整主键，复合键的各列不可独立取并集
        BoolQueryBuilder filter = QueryBuilders.boolQuery().minimumShouldMatch(1);
        for (List<Object> key : keys) {
            BoolQueryBuilder tuple = QueryBuilders.boolQuery();
            for (int i = 0; i < fields.size(); i++) {
                tuple.filter(QueryBuilders.termQuery(fields.get(i), key.get(i)));
            }
            filter.should(tuple);
        }
        SearchSourceBuilder source = new SearchSourceBuilder().query(filter).size(pageSize).trackTotalHits(true)
            .fetchSource(false).storedField("_routing").sort(SortBuilders.fieldSort("_doc"));
        SearchRequest request = new SearchRequest(index).source(source).scroll(KEEP_ALIVE).allowPartialSearchResults(false);
        SearchResponse page = transport() ? connection.getTransportClient().search(request).actionGet()
            : connection.getRestHighLevelClient().search(request, RequestOptions.DEFAULT);
        TotalHits total = null;
        Map<String, String> result = new LinkedHashMap<>();
        while (true) {
            // 保留服务端最近返回的游标，以便后续响应缺少游标时仍能释放搜索上下文
            String pageScrollId = page.getScrollId();
            if (pageScrollId != null) {
                scrollId = pageScrollId;
            }
            if (page.isTimedOut() || page.getFailedShards() != 0) {
                throw new IllegalStateException("Incomplete document ID page for " + index + ", timedOut="
                    + page.isTimedOut() + ", failedShards=" + page.getFailedShards());
            }
            // 首页统计整个快照的精确命中数，按 _doc 排序的续页收集满一页时 ES 可返回 terminated_early
            if (total == null) {
                total = page.getHits().getTotalHits();
                if (total == null || total.relation != TotalHits.Relation.EQUAL_TO
                    || Boolean.TRUE.equals(page.isTerminatedEarly())) {
                    throw new IllegalStateException("Inexact document ID total for " + index + ", total=" + total
                        + ", terminatedEarly=" + page.isTerminatedEarly());
                }
            }
            for (SearchHit hit : page.getHits()) {
                DocumentField routing = hit.field("_routing");
                result.put(hit.getId(), routing == null ? null : routing.getValue());
            }
            // 收齐首页声明的不同文档 ID 后才允许增量对账使用结果
            if (result.size() == total.value) {
                return result;
            }
            // 提前结束、缺少游标或重复 ID 均不能作为完整结果返回
            if (page.getHits().getHits().length == 0 || pageScrollId == null) {
                throw new IllegalStateException("Incomplete document ID count for " + index + ", expected "
                    + total.value + ", read " + result.size());
            }
            SearchScrollRequest next = new SearchScrollRequest(pageScrollId).scroll(KEEP_ALIVE);
            page = transport() ? connection.getTransportClient().searchScroll(next).actionGet()
                : connection.getRestHighLevelClient().scroll(next, RequestOptions.DEFAULT);
        }
    }

    /**
     * 判断连接使用的 ES 客户端类型
     *
     * @return 已配置 Transport 客户端时返回 true
     */
    private boolean transport() {
        return connection.getMode() == ESConnection.ESClientMode.TRANSPORT;
    }

    /**
     * 释放最后一个滚动游标，异常退出时同样释放服务器资源
     *
     * @throws IOException 清理游标的客户端调用失败
     */
    @Override
    public void close() throws IOException {
        if (scrollId != null) {
            ClearScrollRequest clear = new ClearScrollRequest();
            clear.addScrollId(scrollId);
            ClearScrollResponse response = transport() ? connection.getTransportClient().clearScroll(clear).actionGet()
                : connection.getRestHighLevelClient().clearScroll(clear, RequestOptions.DEFAULT);
            if (!response.isSucceeded()) {
                throw new IOException("Failed to close document ID scroll");
            }
        }
    }
}
