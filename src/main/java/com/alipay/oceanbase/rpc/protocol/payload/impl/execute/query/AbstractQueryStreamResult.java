/*-
 * #%L
 * OBKV Table Client Framework
 * %%
 * Copyright (C) 2021 OceanBase
 * %%
 * OBKV Table Client Framework is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 * #L%
 */

package com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query;

import com.alipay.oceanbase.rpc.ObTableClient;
import com.alipay.oceanbase.rpc.bolt.transport.ObTableConnection;
import com.alipay.oceanbase.rpc.bolt.transport.TransportCodes;
import com.alipay.oceanbase.rpc.exception.*;
import com.alipay.oceanbase.rpc.location.model.TableEntry;
import com.alipay.oceanbase.rpc.location.model.partition.ObPair;
import com.alipay.oceanbase.rpc.protocol.payload.AbstractPayload;
import com.alipay.oceanbase.rpc.protocol.payload.ObPayload;
import com.alipay.oceanbase.rpc.protocol.payload.Pcodes;
import com.alipay.oceanbase.rpc.protocol.payload.ResultCodes;
import com.alipay.oceanbase.rpc.protocol.payload.impl.ObObj;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.*;
import com.alipay.oceanbase.rpc.protocol.payload.impl.ObRowKey;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.syncquery.ObTableQueryAsyncRequest;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.syncquery.ObQueryOperationType;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.syncquery.ObTableQueryAsyncResult;
import com.alipay.oceanbase.rpc.table.ObTable;
import com.alipay.oceanbase.rpc.table.ObTableParam;
import io.netty.buffer.ByteBuf;
import org.slf4j.Logger;

import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static com.alipay.oceanbase.rpc.protocol.payload.Constants.INVALID_TABLET_ID;
import static com.alipay.oceanbase.rpc.util.TableClientLoggerFactory.RUNTIME;

public abstract class AbstractQueryStreamResult extends AbstractPayload implements
                                                                       QueryStreamResult {

    protected ReentrantLock                                                    lock                = new ReentrantLock();
    protected volatile boolean                                                 initialized         = false;
    protected volatile boolean                                                 closed              = false;
    protected volatile List<ObObj>                                             row                 = null;
    protected volatile int                                                     rowIndex            = -1;
    protected ObTableQuery                                                     tableQuery;
    protected long                                                             operationTimeout    = -1;
    protected String                                                           tableName;
    // use to store the TableEntry Key:
    // primary index or local index: key is primary table name
    // global index: key is index table name (be like: __idx_<data_table_id>_<index_name>)
    protected String                                                           indexTableName;
    protected ObTableEntityType                                                entityType;
    protected OHOperationType                                                  hbaseOpType = OHOperationType.INVALID;
    protected int                                                              optionFlags;
    protected Map<Long, ObPair<Long, ObTableParam>>                            expectant;
    protected List<String>                                                     cacheProperties     = new LinkedList<String>();
    protected LinkedList<List<ObObj>>                                          cacheRows           = new LinkedList<List<ObObj>>();
    protected ArrayDeque<ObHBaseCellBatch>                                     cacheHBaseCellBatches = new ArrayDeque<ObHBaseCellBatch>();
    protected ObHBaseCellBatch                                                 currentHBaseCellBatch;
    protected int                                                              currentHBaseCellIndex = -1;
    protected boolean                                                          currentHBaseCell;
    private LinkedList<ObPair<ObPair<Long, ObTableParam>, ObTableQueryResult>> partitionLastResult = new LinkedList<ObPair<ObPair<Long, ObTableParam>, ObTableQueryResult>>();
    private ObReadConsistency                                                  readConsistency     = ObReadConsistency.STRONG;
    // ObRowKey objs: [startKey, MIN_OBJECT, MIN_OBJECT]
    public List<ObObj>                                                         currentStartKey;
    protected ObTableClient                                                    client;

    /*
     * Get pcode.
     */
    @Override
    public int getPcode() {
        return Pcodes.OB_TABLE_API_EXECUTE_QUERY;
    }

    /*
     * Encode.
     */
    @Override
    public byte[] encode() {
        throw new FeatureNotSupportedException("stream result can not decode from bytes");
    }

    /*
     * Decode.
     */
    @Override
    public Object decode(ByteBuf buf) {
        throw new FeatureNotSupportedException("stream result can not decode from bytes");
    }

    /*
     * Get payload content size.
     */
    @Override
    public long getPayloadContentSize() {
        throw new FeatureNotSupportedException("stream result has no pay load size");
    }

    /*
     * Common logic for execute, send the query request to server
     */
    protected ObPayload commonExecute(ObTableClient client, Logger logger,
                                      ObPair<Long, ObTableParam> partIdWithIndex,
                                      ObPayload request,
                                      AtomicReference<ObTableConnection> connectionRef)
                                                                                       throws Exception {
        ObPayload result;
        ObTable subObTable = partIdWithIndex.getRight().getObTable();
        boolean needRefreshPartitionLocation = false;
        int tryTimes = 0;
        long startExecute = System.currentTimeMillis();
        Set<String> failedServerList = null;
        boolean canSwitchReplica = request instanceof ObTableQueryRequest
            || (request instanceof ObTableQueryAsyncRequest
                && ((ObTableQueryAsyncRequest) request).getQueryType() == ObQueryOperationType.QUERY_START);
        while (true) {
            client.checkStatus();
            long currentExecute = System.currentTimeMillis();
            long costMillis = currentExecute - startExecute;
            if (costMillis > client.getRuntimeMaxWait()) {
                long uniqueId = request.getUniqueId();
                long sequence = request.getSequence();
                String trace = String.format("Y%X-%016X", uniqueId, sequence);
                throw new ObTableTimeoutExcetion("[" + trace + "]" + " has tried " + tryTimes
                                                 + " times and it has waited " + costMillis
                                                 + "/ms which exceeds response timeout "
                                                 + client.getRuntimeMaxWait() + "/ms");
            }
            tryTimes++;
            try {
                if (tryTimes > 1) {
                    if (client.isOdpMode()) {
                        subObTable = client.getOdpTable();
                    } else {
                        if (needRefreshPartitionLocation) {
                            // refresh partition
                            TableEntry tableEntry = client.getOrRefreshTableEntry(indexTableName,
                                false);
                            client.refreshTableLocationByTabletId(indexTableName,
                                client.getTabletIdByPartId(tableEntry, partIdWithIndex.getLeft()));
                            subObTable = client.getTableRoute().getTableWithPartId(indexTableName,
                                partIdWithIndex.getRight().getTabletId(), readConsistency, failedServerList).getObTable();
                        }
                    }
                }
                if (client.isOdpMode()) {
                    result = subObTable.executeWithConnection(request, connectionRef);
                } else {
                    result = subObTable.execute(request);
                    if (result != null && result.getPcode() == Pcodes.OB_TABLE_API_MOVE) {
                        ObTableApiMove moveResponse = (ObTableApiMove) result;
                        subObTable = client.getTable(moveResponse);
                        result = subObTable.execute(request);
                        if (result instanceof ObTableApiMove) {
                            ObTableApiMove move = (ObTableApiMove) result;
                            logger
                                .info(
                                    "The server has not yet completed the master switch, and returned an incorrect leader with an IP address of {}. "
                                            + "Rerouting return IP is {}", moveResponse
                                        .getReplica().getServer().ipToString(), move.getReplica()
                                        .getServer().ipToString());
                            throw new ObTableRoutingWrongException();
                        }
                    } else if (result != null && result.isRoutingWrong()) {
                        TableEntry tableEntry = result.isNeedRefreshMeta() ?
                                client.getOrRefreshTableEntry(indexTableName, true) :
                                client.getOrRefreshTableEntry(indexTableName, false);
                        long tabletId = client.getTabletIdByPartId(tableEntry, partIdWithIndex.getLeft());
                        client.refreshTableLocationByTabletId(indexTableName, tabletId);
                        logger.info("errors happened in server and retried successfully, server ip:port is {}:{}, tableName: {}, need_refresh_meta: {}, tabletId: {}",
                                subObTable.getIp(), subObTable.getPort(), indexTableName, result.isNeedRefreshMeta(), tabletId);
                    }
                }
                if (!client.isOdpMode()) {
                    // Subsequent pages must use the server which created the session.
                    partIdWithIndex.getRight().setObTable(subObTable);
                }
                client.resetExecuteContinuousFailureCount(indexTableName);
                break;
            } catch (Exception e) {
                if (client.isOdpMode()) {
                    // if exceptions need to retry, retry to timeout
                    if (e instanceof ObTableException
                        && ((ObTableException) e).isNeedRetryError()) {
                        logger
                            .info(
                                "tablename:{} stream query execute while meet Exception in odp mode needing retry, errorCode: {}, errorMsg: {}, try times {}",
                                indexTableName, ((ObTableException) e).getErrorCode(),
                                e.getMessage(), tryTimes);
                    } else {
                        throw e;
                    }
                } else {
                    needRefreshPartitionLocation = true;
                    if (e instanceof ObTableReplicaNotReadableException) {
                        // A session ID cannot be replayed on a different replica.
                        needRefreshPartitionLocation = canSwitchReplica;
                        if (System.currentTimeMillis() - startExecute < client.getRuntimeMaxWait()) {
                            logger.warn(
                                "tablename:{} partition id:{} retry when replica not readable: {}",
                                indexTableName, partIdWithIndex.getLeft(), e.getMessage(), e);
                            if (canSwitchReplica) {
                                if (failedServerList == null) {
                                    failedServerList = new HashSet<String>();
                                }
                                failedServerList.add(subObTable.getIp() + ":" + subObTable.getPort());
                            }
                        } else {
                            logger
                                .warn(
                                    "tablename:{} partition id:{} execute retry to timeout when replica not readable: {}",
                                    indexTableName, partIdWithIndex.getLeft(), e.getMessage(), e);
                            throw e;
                        }
                    } else if (e instanceof ObTableGlobalIndexRouteException) {
                        // retry to timeout
                        if (System.currentTimeMillis() - startExecute < client.getRuntimeMaxWait()) {
                            logger
                                    .warn(
                                            "meet global index route exception: indexTableName:{} partition id:{}, errorCode: {}, retry times {}",
                                            indexTableName, partIdWithIndex.getLeft(),
                                            ((ObTableException) e).getErrorCode(), tryTimes, e);
                            indexTableName = client.getIndexTableName(tableName,
                                    tableQuery.getIndexName(), tableQuery.getScanRangeColumns(), true);
                        } else {
                            throw e;
                        }
                    } else if (e instanceof ObTableException) {
                        if ((((ObTableException) e).getErrorCode() == ResultCodes.OB_TABLE_NOT_EXIST.errorCode
                             || ((ObTableException) e).getErrorCode() == ResultCodes.OB_NOT_SUPPORTED.errorCode
                                || ((ObTableException) e).getErrorCode() == ResultCodes.OB_SCHEMA_ERROR.errorCode)
                            && ((request instanceof ObTableQueryAsyncRequest && ((ObTableQueryAsyncRequest) request)
                                .getObTableQueryRequest().getTableQuery().isHbaseQuery()) || (request instanceof ObTableQueryRequest && ((ObTableQueryRequest) request)
                                .getTableQuery().isHbaseQuery()))
                            && client.getTableGroupInverted().get(indexTableName) != null) {
                            // table not exists && hbase mode && table group exists , three condition both
                            client.eraseTableGroupFromCache(tableName);
                            // try to get new tableGroup cache
                            indexTableName = client.tryGetTableNameFromTableGroupCache(tableName,
                                true);
                        }
                        if (((ObTableException) e).isNeedRefreshTableEntry()) {
                            if (client.isRetryOnChangeMasterTimes()) {
                                // tablet not exists, refresh table entry
                                // if the error is error like LS_NOT_EXIST, for refreshing the correct ls_id, need to erase tableEntry cached to fetch a new one
                                // if the tableEntry is not cached in this client, tableEntry will refresh meta information and its tablet-ls information
                                // if the server has the capacity to distribute ls request, no need to refresh ls_id and so tablet location
                                if (e instanceof ObTableNeedFetchMetaException) {
                                    TableEntry tableEntry = client.getOrRefreshTableEntry(indexTableName, true);
                                    if (((ObTableNeedFetchMetaException) e).isNeedRefreshMetaAndLocation()) {
                                        long tabletId = client.getTabletIdByPartId(tableEntry, partIdWithIndex.getLeft());
                                        client.refreshTableLocationByTabletId(indexTableName,
                                            tabletId);
                                    }
                                    throw e;
                                }
                            } else {
                                String logMessage = String
                                    .format(
                                        "retry is disabled while meet NeedRefresh Exception, table name: %s, errorCode: %d",
                                        indexTableName, ((ObTableException) e).getErrorCode());
                                client.calculateContinuousFailure(indexTableName, e.getMessage());
                                throw new ObTableRetryExhaustedException(logMessage, e);
                            }
                        } else if (((ObTableException) e).isNeedRetryError()) {
                            // retry server errors, no need to refresh partition location
                            needRefreshPartitionLocation = false;
                            if (client.isRetryOnChangeMasterTimes()) {
                                logger
                                    .info(
                                        "execute while meet server error, need to retry, errorCode: {}, tableName: {}, errorMsg: {}, try times {}",
                                        ((ObTableException) e).getErrorCode(), indexTableName,
                                        e.getMessage(), tryTimes);
                            } else {
                                String logMessage = String
                                    .format(
                                        "retry is disabled while meet NeedRefresh Exception, table name: %s, errorCode: %d",
                                        indexTableName, ((ObTableException) e).getErrorCode());
                                client.calculateContinuousFailure(indexTableName, e.getMessage());
                                throw new ObTableRetryExhaustedException(logMessage, e);
                            }
                        } else {
                            if (e instanceof ObTableTransportException
                                && ((ObTableTransportException) e).getErrorCode() == TransportCodes.BOLT_TIMEOUT) {
                                logger.debug("query meet transport timeout, obTable ip:port is {}:{}",
                                        subObTable.getIp(), subObTable.getPort());
                                long tabletId = partIdWithIndex.getRight().getTabletId();
                                subObTable.setDirty();
                                client.dealWithRpcTimeoutForSingleTablet(subObTable.getObServerAddr(), indexTableName, tabletId);
                            }
                            client.calculateContinuousFailure(indexTableName, e.getMessage());
                            throw e;
                        }
                    } else {
                        client.calculateContinuousFailure(indexTableName, e.getMessage());
                        throw e;
                    }
                }
            }
            Thread.sleep(client.getRuntimeRetryInterval());
        }
        return result;
    }

    /*
     * RenewLease.
     */
    public void renewLease() throws Exception {
        throw new IllegalStateException("renew only support stream query");
    }

    /*
     * Next.
     */
    public boolean next() throws Exception {
        checkStatus();
        lock.lock();
        try {
            // firstly, refer to the cache
            if (hasCachedRows()) {
                nextRow();
                return true;
            }
            // secondly, refer to the last stream result
            ObPair<ObPair<Long, ObTableParam>, ObTableQueryResult> referLastResult;
            while ((referLastResult = partitionLastResult.poll()) != null) {

                ObTableQueryResult lastResult = referLastResult.getRight();
                if (lastResult.isStream() && lastResult.isStreamNext()) {
                    ObTableQueryResult tableQueryResult = referToLastStreamResult(
                        referLastResult.getLeft(), lastResult);
                    if (tableQueryResult.getRowCount() == 0) {
                        continue;
                    }
                    nextRow();
                    return true;
                }
            }

            // lastly, refer to the new partition
            boolean hasNext = false;
            List<Map.Entry<Long, ObPair<Long, ObTableParam>>> referPartition = new ArrayList<Map.Entry<Long, ObPair<Long, ObTableParam>>>();
            Iterator<Map.Entry<Long, ObPair<Long, ObTableParam>>> it = expectant.entrySet()
                .iterator();
            while (it.hasNext()) {
                Map.Entry<Long, ObPair<Long, ObTableParam>> entry = it.next();
                referPartition.add(entry);
                try {
                    // Mark the refer partition
                    referPartition.add(entry);

                    // Try accessing the new partition
                    ObTableQueryResult tableQueryResult = (ObTableQueryResult) referToNewPartition(entry
                        .getValue());

                    if (tableQueryResult.getRowCount() == 0) {
                        continue;
                    }

                    hasNext = true;
                    nextRow();
                    break;

                } catch (Exception e) {
                    if (shouldRetry(e)) {
                        // TODO: need to skip over the partitions that have been scanned
                        setExpectant(refreshPartition(tableQuery, tableName));
                        // Reset the iterator to start over
                        it = expectant.entrySet().iterator();
                        referPartition.clear(); // Clear the referPartition if needed
                    } else {
                        throw e;
                    }
                }
            }

            for (Map.Entry<Long, ObPair<Long, ObTableParam>> entry : expectant.entrySet()) {
                // mark the refer partition
                referPartition.add(entry);
                ObTableQueryResult tableQueryResult = (ObTableQueryResult) referToNewPartition(entry
                    .getValue());
                if (tableQueryResult.getRowCount() == 0) {
                    continue;
                }
                hasNext = true;
                nextRow();
                break;
            }

            // remove refer partition
            for (Map.Entry<Long, ObPair<Long, ObTableParam>> entry : referPartition) {
                expectant.remove(entry.getKey());
            }

            return hasNext;
        } finally {
            lock.unlock();
        }
    }

    protected Map<Long, ObPair<Long, ObTableParam>> buildAllPartitions(ObTableClient client, ObTableQuery tableQuery, String tableName) throws Exception {
        Map<Long, ObPair<Long, ObTableParam>> partitionObTables = new LinkedHashMap<>();
        String indexName = tableQuery.getIndexName();
        if (!client.isOdpMode()) {
            indexTableName = client.getIndexTableName(tableName, indexName, tableQuery.getScanRangeColumns(), false);
        }

        for (ObNewRange range : tableQuery.getKeyRanges()) {
            ObRowKey startKey = range.getStartKey();
            int startKeySize = startKey.getObjs().size();
            ObRowKey endKey = range.getEndKey();
            int endKeySize = endKey.getObjs().size();
            Object[] start = new Object[startKeySize];
            Object[] end = new Object[endKeySize];

            for (int i = 0; i < startKeySize; i++) {
                start[i] = startKey.getObj(i).isMinObj() || startKey.getObj(i).isMaxObj() ?
                        startKey.getObj(i) : startKey.getObj(i).getValue();
            }

            for (int i = 0; i < endKeySize; i++) {
                end[i] = endKey.getObj(i).isMinObj() || endKey.getObj(i).isMaxObj() ?
                        endKey.getObj(i) : endKey.getObj(i).getValue();
            }

            ObBorderFlag borderFlag = range.getBorderFlag();
            List<ObTableParam> params = client.getTableRoute().getTableParams(indexTableName,
                    tableQuery, start, borderFlag.isInclusiveStart(), end, borderFlag.isInclusiveEnd(), readConsistency);

            if (tableQuery.getScanOrder() == ObScanOrder.Reverse) {
                for (int i = params.size() - 1; i >= 0; i--) {
                    ObTableParam param = params.get(i);
                    partitionObTables.put(param.getPartId(), new ObPair<>(param.getPartId(), param));
                }
            } else {
                for (ObTableParam param : params) {
                    partitionObTables.put(param.getPartId(), new ObPair<>(param.getPartId(), param));
                }
            }
        }

        return partitionObTables;
    }

    protected Map<Long, ObPair<Long, ObTableParam>> buildFirstPartitions(ObTableClient client, ObTableQuery tableQuery, String tableName) throws Exception {
        Map<Long, ObPair<Long, ObTableParam>> partitionObTables = new LinkedHashMap<>();
        String indexName = tableQuery.getIndexName();

        if (!this.client.isOdpMode()) {
            indexTableName = client.getIndexTableName(tableName, indexName, tableQuery.getScanRangeColumns(), false);
        }

        if (tableQuery.getKeyRanges().isEmpty()) {
            throw new IllegalArgumentException("query ranges is empty");
        } else {
            ObNewRange range = tableQuery.getKeyRanges().get(0);
            ObRowKey startKey = range.getStartKey();
            int startKeySize = startKey.getObjs().size();
            Object[] start = new Object[startKeySize];

            for (int i = 0; i < startKeySize; i++) {
                start[i] = startKey.getObj(i).isMinObj() || startKey.getObj(i).isMaxObj() ?
                        startKey.getObj(i) : startKey.getObj(i).getValue();
            }

            if (this.entityType == ObTableEntityType.HKV && client.isTableGroupName(tableName)) {
                indexTableName = client.tryGetTableNameFromTableGroupCache(tableName, false);
            }
            ObBorderFlag borderFlag = range.getBorderFlag();
            List<ObTableParam> params = this.client.getTableRoute().getTableParams(indexTableName, tableQuery, start,     
                    borderFlag.isInclusiveStart(), start, borderFlag.isInclusiveEnd(), readConsistency);

            partitionObTables.put(INVALID_TABLET_ID, new ObPair<>(params.get(0).getPartId(), params.get(0)));
        }

        return partitionObTables;
    }

    protected void nextRow() {
        rowIndex = rowIndex + 1;
        row = null;
        currentStartKey = null;
        currentHBaseCell = false;

        if (!cacheRows.isEmpty()) {
            row = cacheRows.poll();
            currentStartKey = row;
            return;
        }

        while (currentHBaseCellBatch == null
               || currentHBaseCellIndex + 1 >= currentHBaseCellBatch.size()) {
            currentHBaseCellBatch = cacheHBaseCellBatches.pollFirst();
            currentHBaseCellIndex = -1;
            if (currentHBaseCellBatch == null) {
                return;
        }
        }

        currentHBaseCellIndex++;
        currentHBaseCell = true;
    }

    protected boolean hasCachedRows() {
        if (!cacheRows.isEmpty() || !cacheHBaseCellBatches.isEmpty()) {
            return true;
        }
        return currentHBaseCellBatch != null
               && currentHBaseCellIndex + 1 < currentHBaseCellBatch.size();
    }

    protected void checkStatus() throws IllegalStateException {
        if (!initialized) {
            throw new IllegalStateException("table " + indexTableName
                                            + "query stream result is not initialized");
        }

        if (closed) {
            throw new IllegalStateException("table " + indexTableName
                                            + " query stream result is closed");
        }
    }

    protected ObTableQueryResult checkObTableQueryResult(Object result) {
        if (result == null) {
            throw new ObTableException("client get unexpected NULL result");
        }

        if (!(result instanceof ObTableQueryResult)) {
            throw new ObTableException("client get unexpected result: "
                                       + result.getClass().getName() + "expect "
                                       + ObTableQueryResult.class.getName());
        }
        return (ObTableQueryResult) result;
    }

    protected ObTableQueryAsyncResult checkObTableQueryAsyncResult(Object result) {
        if (result == null) {
            throw new ObTableException("client get unexpected NULL result");
        }

        if (!(result instanceof ObTableQueryAsyncResult)) {
            throw new ObTableException("client get unexpected result: "
                                       + result.getClass().getName() + "expect "
                                       + ObTableQueryAsyncResult.class.getName());
        }
        return (ObTableQueryAsyncResult) result;
    }

    private ObTableQueryResult referToLastStreamResult(ObPair<Long, ObTableParam> partIdWithObTable,
                                                       ObTableQueryResult lastResult)
                                                                                     throws Exception {
        ObTableStreamRequest streamRequest = new ObTableStreamRequest();
        streamRequest.setSessionId(lastResult.getSessionId());
        streamRequest.setStreamNext();
        if (operationTimeout > 0) {
            streamRequest.setTimeout(operationTimeout);
        } else {
            streamRequest.setTimeout(partIdWithObTable.getRight().getObTable()
                .getObTableOperationTimeout());
        }
        return execute(partIdWithObTable, streamRequest);
    }

    private void closeLastStreamResult(ObPair<Long, ObTableParam> partIdWithObTable,
                                       ObTableQueryResult lastResult) throws Exception {
        ObTableStreamRequest streamRequest = new ObTableStreamRequest();
        streamRequest.setSessionId(lastResult.getSessionId());
        streamRequest.setStreamLast();
        if (operationTimeout > 0) {
            streamRequest.setTimeout(operationTimeout);
        } else {
            streamRequest.setTimeout(partIdWithObTable.getRight().getObTable()
                .getObTableOperationTimeout());
        }
        partIdWithObTable.getRight().getObTable().execute(streamRequest);
    }

    protected abstract ObPayload referToNewPartition(ObPair<Long, ObTableParam> partIdWithObTable)
                                                                                                  throws Exception;

    protected abstract ObTableQueryResult execute(ObPair<Long, ObTableParam> partIdWithObTable,
                                                  ObPayload streamRequest) throws Exception;

    protected abstract ObTableQueryAsyncResult executeAsync(ObPair<Long, ObTableParam> partIdWithObTable,
                                                            ObPayload streamRequest)
                                                                                    throws Exception;

    protected abstract Map<Long, ObPair<Long, ObTableParam>> refreshPartition(ObTableQuery tableQuery,
                                                                              String tableName)
                                                                                               throws Exception;

    private void resetCachedResult() {
        cacheRows.clear();
        cacheHBaseCellBatches.clear();
        currentHBaseCellBatch = null;
        currentHBaseCellIndex = -1;
        currentHBaseCell = false;
        cacheProperties.clear();
        partitionLastResult.clear();
    }

    protected void cacheResultRows(ObTableQueryResult tableQueryResult) {
        ObHBaseCellBatch batch = tableQueryResult.getHBaseCellBatch();
        if (batch != null && cacheRows.isEmpty()) {
            cacheHBaseCellBatches.addLast(batch);
        } else {
            materializeCachedHBaseCells();
            cacheRows.addAll(tableQueryResult.getPropertiesRows());
        }
        cacheProperties = tableQueryResult.getPropertiesNames();
    }

    protected void cacheStreamNext(ObPair<Long, ObTableParam> partIdWithObTable,
                                   ObTableQueryResult tableQueryResult) {
        cacheResultRows(tableQueryResult);
        if (tableQueryResult.isStream() && tableQueryResult.isStreamNext()) {
            partitionLastResult.addLast(new ObPair<ObPair<Long, ObTableParam>, ObTableQueryResult>(
                partIdWithObTable, tableQueryResult));
        }
    }

    private void cacheResultRows(ObTableQueryAsyncResult tableQueryAsyncResult) {
        cacheResultRows(tableQueryAsyncResult.getAffectedEntity());
    }

    protected void cacheStreamNext(ObPair<Long, ObTableParam> partIdWithObTable,
                                   ObTableQueryAsyncResult tableQueryAsyncResult) {
        cacheResultRows(tableQueryAsyncResult);
        if (tableQueryAsyncResult.getAffectedEntity().isStream()
            && tableQueryAsyncResult.getAffectedEntity().isStreamNext()) {
            partitionLastResult.addLast(new ObPair<ObPair<Long, ObTableParam>, ObTableQueryResult>(
                partIdWithObTable, tableQueryAsyncResult.getAffectedEntity()));
        }
    }

    protected boolean shouldRetry(Throwable t) {
        return !client.isOdpMode() && t instanceof ObTableNeedFetchMetaException;
    }

    /**
     * Get row.
     */
    public List<ObObj> getRow() {
        if (rowIndex == -1) {
            throw new IllegalStateException("before result set start");
        }
        if (row == null && currentHBaseCell) {
            row = currentHBaseCellBatch.materializeRow(currentHBaseCellIndex);
            currentStartKey = row;
        }
        return row;
    }

    public boolean isCurrentHBaseCell() {
        return currentHBaseCell;
    }

    public ObHBaseCellBatch getCurrentHBaseCellBatch() {
        if (!currentHBaseCell) {
            throw new IllegalStateException("current row is not a compact HBase cell");
        }
        return currentHBaseCellBatch;
    }

    public int getCurrentHBaseCellIndex() {
        if (!currentHBaseCell) {
            throw new IllegalStateException("current row is not a compact HBase cell");
        }
        return currentHBaseCellIndex;
    }

    /**
     * Drain the compact cells for the current HBase row without materializing them as ObObj rows.
     * The method only consumes already cached batches and leaves the first cell of the next row
     * unread. Fetching another stream page remains the responsibility of {@link #next()}.
     */
    public ObHBaseCellRow drainCurrentHBaseRow() {
        lock.lock();
        try {
            checkStatus();
            if (!currentHBaseCell || currentHBaseCellBatch == null || currentHBaseCellIndex < 0) {
                throw new IllegalStateException("current row is not a compact HBase cell");
            }

            byte[] rowKey = currentHBaseCellBatch.getRowKey(currentHBaseCellIndex);
            ObHBaseCellRow hbaseRow = new ObHBaseCellRow(rowKey);

            while (true) {
                ObHBaseCellBatch batch = currentHBaseCellBatch;
                int fromIndex = currentHBaseCellIndex;
                int toIndex = fromIndex + 1;
                while (toIndex < batch.size() && Arrays.equals(rowKey, batch.getRowKey(toIndex))) {
                    toIndex++;
                }

                hbaseRow.addSlice(batch, fromIndex, toIndex);
                currentHBaseCellIndex = toIndex - 1;

                if (toIndex < batch.size()) {
                    break;
                }

                ObHBaseCellBatch nextBatch = cacheHBaseCellBatches.peekFirst();
                while (nextBatch != null && nextBatch.size() == 0) {
                    cacheHBaseCellBatches.pollFirst();
                    nextBatch = cacheHBaseCellBatches.peekFirst();
                }
                if (nextBatch == null || !Arrays.equals(rowKey, nextBatch.getRowKey(0))) {
                    break;
                }

                currentHBaseCellBatch = cacheHBaseCellBatches.pollFirst();
                currentHBaseCellIndex = 0;
            }

            rowIndex += hbaseRow.getCellCount() - 1;
            row = null;
            currentStartKey = null;
            currentHBaseCell = true;
            return hbaseRow;
        } finally {
            lock.unlock();
        }
    }

    protected List<ObObj> getCurrentStartKeyForRetry() {
        if (currentStartKey == null && currentHBaseCell) {
            currentStartKey = currentHBaseCellBatch.materializeRow(currentHBaseCellIndex);
        }
        return currentStartKey;
    }

    /*
     * Get row index.
     */
    @Override
    public int getRowIndex() {
        return rowIndex;
    }

    /*
     * Init.
     */
    @Override
    public void init() throws Exception {
        if (initialized) {
            return;
        }
        if (tableQuery.getBatchSize() == -1) {
            if (!expectant.isEmpty()) {
                Iterator<Map.Entry<Long, ObPair<Long, ObTableParam>>> it = expectant.entrySet()
                    .iterator();
                int retryTimes = 0;
                long startExecute = System.currentTimeMillis();
                while (it.hasNext()) {
                    Map.Entry<Long, ObPair<Long, ObTableParam>> entry = it.next();
                    try {
                        // try access new partition, async will not remove useless expectant
                        referToNewPartition(entry.getValue());
                    } catch (Exception e) {
                        if (shouldRetry(e)) {
                            resetCachedResult();
                            setExpectant(refreshPartition(tableQuery, tableName));
                            it = expectant.entrySet().iterator();
                            retryTimes++;
                            long costMillis = System.currentTimeMillis() - startExecute;
                            if (costMillis > client.getRuntimeMaxWait()) {
                                RUNTIME.error("Fail to get refresh table entry response after {}",
                                    retryTimes);
                                throw new ObTableTimeoutExcetion(
                                    "Fail to get refresh table entry response after " + retryTimes
                                            + "errorCode:"
                                            + ((ObTableNeedFetchMetaException) e).getErrorCode());

                            }
                        } else {
                            throw e;
                        }
                    }
                }
            }
            expectant.clear();
        } else {
            // query not support BatchSize
            throw new ObTableException(
                "simple query not support BatchSize, use executeAsync() instead, BatchSize:"
                        + tableQuery.getBatchSize());
        }
        initialized = true;
    }

    /**
     * Close.
     */
    public void close() throws Exception {
        if (closed) {
            return;
        }
        closed = true;
        ObPair<ObPair<Long, ObTableParam>, ObTableQueryResult> referLastResult;
        while ((referLastResult = partitionLastResult.poll()) != null) {
            ObTableQueryResult lastResult = referLastResult.getRight();
            closeLastStreamResult(referLastResult.getLeft(), lastResult);
        }
    }

    /*
     * Get cache properties.
     */
    public List<String> getCacheProperties() {
        return cacheProperties;
    }

    /*
     * Get cache rows.
     */
    public LinkedList<List<ObObj>> getCacheRows() {
        materializeCachedHBaseCells();
        return cacheRows;
    }

    @Override
    public int getCachedRowCount() {
        int cachedRowCount = cacheRows.size();
        if (currentHBaseCellBatch != null) {
            cachedRowCount += currentHBaseCellBatch.size() - currentHBaseCellIndex - 1;
        }
        for (ObHBaseCellBatch batch : cacheHBaseCellBatches) {
            cachedRowCount += batch.size();
        }
        return cachedRowCount;
    }

    private void materializeCachedHBaseCells() {
        if (currentHBaseCellBatch != null) {
            if (currentHBaseCell && row == null) {
                row = currentHBaseCellBatch.materializeRow(currentHBaseCellIndex);
                currentStartKey = row;
            }
            cacheRows.addAll(currentHBaseCellBatch.materializeRows(currentHBaseCellIndex + 1));
            currentHBaseCellBatch = null;
            currentHBaseCellIndex = -1;
            currentHBaseCell = false;
        }
        ObHBaseCellBatch batch;
        while ((batch = cacheHBaseCellBatches.pollFirst()) != null) {
            cacheRows.addAll(batch.materializeRows(0));
        }
    }

    public LinkedList<ObPair<ObPair<Long, ObTableParam>, ObTableQueryResult>> getPartitionLastResult() {
        return partitionLastResult;
    }

    /*
     * Get table query.
     */
    public ObTableQuery getTableQuery() {
        return tableQuery;
    }

    /*
     * Set table query.
     */
    public void setTableQuery(ObTableQuery tableQuery) {
        this.tableQuery = tableQuery;
    }

    /*
     * Get operation timeout.
     */
    public long getOperationTimeout() {
        return operationTimeout;
    }

    /*
     * Set operation timeout.
     */
    public void setOperationTimeout(long operationTimeout) {
        this.operationTimeout = operationTimeout;
    }

    /*
     * Get table name.
     */
    public String getTableName() {
        return tableName;
    }

    /*
     * Set table name.
     */
    public void setTableName(String tableName) {
        this.tableName = tableName;
    }

    /*
     * Get index table name.
     */
    public String getIndexTableName() {
        return indexTableName;
    }

    /*
     * Set index table name.
     */
    public void setIndexTableName(String indexTableName) {
        this.indexTableName = indexTableName;
    }

    /*
     * Get entity type.
     */
    public ObTableEntityType getEntityType() {
        return entityType;
    }

    /*
     * Set entity type.
     */
    public void setEntityType(ObTableEntityType entityType) {
        this.entityType = entityType;
    }

    public Map<Long, ObPair<Long, ObTableParam>> getExpectant() {
        return expectant;
    }

    /*
     * Set expectant.
     */
    public void setExpectant(Map<Long, ObPair<Long, ObTableParam>> expectant) {
        this.expectant = expectant;
    }

    /*
     * Get Read Consistency
     */
    public ObReadConsistency getReadConsistency() {
        return readConsistency;
    }

    /*
     * Set Read Consistency
     *
     * @param readConsistency
     */
    public void setReadConsistency(ObReadConsistency readConsistency) {
        this.readConsistency = readConsistency;
    }

    /**
     * Get client.
     * @return client
     */
    public ObTableClient getClient() {
        return client;
    }

    /*
     * Set client.
     */
    public void setClient(ObTableClient client) {
        this.client = client;
    }

    public OHOperationType getHbaseOpType() {
        return hbaseOpType;
    }

    public void setOptionFlags(int optionFlags) {
        this.optionFlags = optionFlags;
    }

    public void setHbaseOpType(OHOperationType hbaseOpType) {
        this.hbaseOpType = hbaseOpType;
    }
}
