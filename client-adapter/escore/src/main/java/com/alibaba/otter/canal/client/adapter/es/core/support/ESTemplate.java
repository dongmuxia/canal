package com.alibaba.otter.canal.client.adapter.es.core.support;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import com.alibaba.otter.canal.client.adapter.es.core.config.ESSyncConfig;
import com.alibaba.otter.canal.client.adapter.es.core.config.ESSyncConfig.ESMapping;

/**
 * 不依赖具体 ES 客户端版本的文档转换和读写接口
 *
 * @author Codex 2026-12-10
 */
public interface ESTemplate {

    /** 映射字段中传递父子文档路由的内部键 */
    String PARENT_ROUTING_FIELD = "$parent_routing";

    /**
     * 按完整主键查全已有文档，返回前必须保证前次写入已可见
     *
     * @param mapping 目标索引的映射
     * @param fields 按物理主键顺序排列的 ES 精确匹配字段
     * @param keys 受本批次影响的完整主键元组
     * @return 可修改的文档 ID 与其路由值，无自定义路由时值为 null
     * @throws UnsupportedOperationException 客户端尚未实现完整分页查询
     */
    default Map<String, String> findDocumentIds(ESMapping mapping, List<String> fields, List<List<Object>> keys) {
        // 缺少完整查询能力时必须报错，不能将未知结果当作空集合
        throw new UnsupportedOperationException("Document ID lookup is not implemented by " + getClass().getName());
    }

    /**
     * 插入数据
     *
     * @param mapping 配置对象
     * @param pkVal 主键值
     * @param esFieldData 数据Map
     */
    void insert(ESMapping mapping, Object pkVal, Map<String, Object> esFieldData);

    /**
     * 根据主键更新数据
     *
     * @param mapping 配置对象
     * @param pkVal 主键值
     * @param esFieldData 数据Map
     */
    void update(ESMapping mapping, Object pkVal, Map<String, Object> esFieldData);

    /**
     * update by query
     *
     * @param config 配置对象
     * @param paramsTmp sql查询条件
     * @param esFieldData 数据Map
     */
    void updateByQuery(ESSyncConfig config, Map<String, Object> paramsTmp, Map<String, Object> esFieldData);

    /**
     * 通过主键删除数据
     *
     * @param mapping 配置对象
     * @param pkVal 主键值
     * @param esFieldData 数据Map
     */
    void delete(ESMapping mapping, Object pkVal, Map<String, Object> esFieldData);

    /**
     * 提交批次
     */
    void commit();

    /**
     * 丢弃当前请求缓冲区，失败批次由消费框架使用原事件重新构建
     */
    void resetBulkRequestBuilder();

    Object getValFromRS(ESMapping mapping, ResultSet resultSet, String fieldName,
                        String columnName) throws SQLException;

    Object getESDataFromRS(ESMapping mapping, ResultSet resultSet, Map<String, Object> esFieldData) throws SQLException;

    Object getIdValFromRS(ESMapping mapping, ResultSet resultSet) throws SQLException;

    Object getESDataFromRS(ESMapping mapping, ResultSet resultSet, Map<String, Object> dmlOld, Map<String, Object> esFieldData) throws SQLException;

    Object getValFromData(ESMapping mapping, Map<String, Object> dmlData, String fieldName, String columnName);

    Object getESDataFromDmlData(ESMapping mapping, Map<String, Object> dmlData, Map<String, Object> esFieldData);

    Object getESDataFromDmlData(ESMapping mapping,String owner, Map<String, Object> dmlData, Map<String, Object> dmlOld, Map<String, Object> esFieldData);
}
