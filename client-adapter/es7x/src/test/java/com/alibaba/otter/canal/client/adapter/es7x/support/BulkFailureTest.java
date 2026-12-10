package com.alibaba.otter.canal.client.adapter.es7x.support;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.RestStatus;
import org.junit.Assert;
import org.junit.Test;

/**
 * 区分批量响应中的真实失败与重复删除一个不存在的文档
 *
 * @author Codex 2026-12-10
 */
public class BulkFailureTest {

    /**
     * 已部分成功的批量请求仍需将必要更新或索引缺失的 404 上报给调用方
     */
    @Test
    public void shouldPropagateFailedItemsIncludingNotFound() {
        for (DocWriteRequest.OpType type : new DocWriteRequest.OpType[] {DocWriteRequest.OpType.UPDATE,
            DocWriteRequest.OpType.DELETE}) {
            ResourceNotFoundException cause = new ResourceNotFoundException("missing target");
            BulkItemResponse.Failure failure = new BulkItemResponse.Failure("sample", "_doc", "absent", cause,
                RestStatus.NOT_FOUND);
            BulkItemResponse failed = new BulkItemResponse(1, type, failure);
            ESConnection.ES7xBulkResponse response = response(missingDocument(), failed);
            Assert.assertTrue(response.hasFailures());
            try {
                response.requireSuccessfulWrites();
                Assert.fail("A failed item must stop the delete phase");
            } catch (IllegalStateException expected) {
                Assert.assertSame(cause, expected.getCause());
            }
        }
    }

    /**
     * 重复删除相同 ID 的正常结果不触发重试
     */
    @Test
    public void shouldAcceptIdempotentDelete() {
        ESConnection.ES7xBulkResponse response = response(missingDocument());
        Assert.assertFalse(response.hasFailures());
        response.requireSuccessfulWrites();
    }

    /**
     * 全量 ETL 的既有入口仍记录缺失目标，增量的严格检查独立生效
     */
    @Test
    public void shouldPreserveEtlMissingTargetHandling() {
        BulkItemResponse.Failure missing = new BulkItemResponse.Failure("sample", "_doc", "missing",
            new ResourceNotFoundException("missing ETL update target"), RestStatus.NOT_FOUND);
        response(new BulkItemResponse(0, DocWriteRequest.OpType.UPDATE, missing)).processFailBulkResponse("ETL");
    }

    /**
     * 构造分片正常执行删除且文档已经不存在的响应
     *
     * @return 不含 Failure 的删除项
     */
    private BulkItemResponse missingDocument() {
        DeleteResponse deleted = new DeleteResponse(new ShardId("sample", "uuid", 0), "_doc", "absent", 1, 1, 1, false);
        return new BulkItemResponse(0, DocWriteRequest.OpType.DELETE, deleted);
    }

    /**
     * 使用原生 ES7 结果构造适配器实际接收的批量响应
     *
     * @param items 按请求顺序排列的执行结果
     * @return 用于验证适配器错误传播的响应
     */
    private ESConnection.ES7xBulkResponse response(BulkItemResponse... items) {
        return new ESConnection.ES7xBulkResponse(new BulkResponse(items, 1L));
    }
}
