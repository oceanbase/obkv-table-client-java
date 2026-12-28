package com.alipay.oceanbase.rpc.protocol.payload.impl.execute;

import com.alipay.oceanbase.rpc.ObGlobal;
import com.alipay.oceanbase.rpc.ObTableClient;
import com.alipay.oceanbase.rpc.ObVersionInfo;
import com.alipay.oceanbase.rpc.location.model.partition.ObPair;
import com.alipay.oceanbase.rpc.protocol.payload.ObPayload;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.mutate.ObTableQueryAndMutate;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.mutate.ObTableQueryAndMutateRequest;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query.AbstractQueryStreamResult;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query.ObHTableFilter;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query.ObTableQuery;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query.ObTableQueryRequest;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query.ObTableQueryResult;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.syncquery.ObTableQueryAsyncRequest;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.syncquery.ObTableQueryAsyncResult;
import com.alipay.oceanbase.rpc.stream.ObTableClientQueryAsyncStreamResult;
import com.alipay.oceanbase.rpc.stream.ObTableClientQueryStreamResult;
import com.alipay.oceanbase.rpc.table.ObTable;
import com.alipay.oceanbase.rpc.table.ObTableParam;
import com.alipay.oceanbase.rpc.table.ObTableServerCapacity;
import io.netty.buffer.Unpooled;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.HashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

public class RequestOptionsTest {
    private static final ObVersionInfo HIGH = new ObVersionInfo(ObGlobal.OB_VERSION_4_4_1_0, 0);
    private static final ObVersionInfo LOW = new ObVersionInfo(ObGlobal.calcVersion(4, 3, 5, 0), 0);

    private static ObTableAbstractOperationRequest request(boolean mutate) {
        ObTableAbstractOperationRequest request;
        if (mutate) {
            ObTableQueryAndMutate body = new ObTableQueryAndMutate();
            body.setTableQuery(new ObTableQuery());
            body.setMutations(new ObTableBatchOperation());
            ObTableQueryAndMutateRequest mutation = new ObTableQueryAndMutateRequest();
            mutation.setTableQueryAndMutate(body);
            request = mutation;
        } else {
            ObTableQueryRequest query = new ObTableQueryRequest();
            query.setTableQuery(new ObTableQuery());
            request = query;
        }
        request.setTableName("t");
        request.setWireVersion(HIGH);
        return request;
    }

    @Test
    public void combinedFlagsRoundTripWithoutChangingOtherRequests() {
        for (boolean mutate : new boolean[] { false, true }) {
            for (int flags : new int[] { 0, 8, 16, 24 }) {
                ObTableAbstractOperationRequest first = request(mutate);
                first.setServerCanRetry((flags & 8) != 0);
                first.setNeedTabletId((flags & 16) != 0);
                ObTableAbstractOperationRequest second = request(!mutate);
                second.setServerCanRetry((flags & 8) == 0);
                second.setNeedTabletId((flags & 16) == 0);
                second.setWireVersion(LOW);
                byte[] encoded = first.encode();
                assertEquals(flags, encoded[encoded.length - 2]);
                ObTableAbstractOperationRequest decoded = request(mutate);
                decoded.decode(Unpooled.wrappedBuffer(encoded));
                assertEquals((flags & 8) != 0, decoded.getServerCanRetry());
                assertEquals((flags & 16) != 0, decoded.getNeedTabletId());
                assertArrayEquals(encoded, decoded.encode());
                byte[] other = second.encode();
                assertEquals(24 ^ flags, other[other.length - 2]);
            }
        }
    }

    @Test
    public void concurrentEncodersKeepTheirOwnOptions() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CyclicBarrier ready = new CyclicBarrier(2);
        try {
            Future<Integer> query = pool.submit(() -> encodeAfterBarrier(false, ready));
            Future<Integer> mutation = pool.submit(() -> encodeAfterBarrier(true, ready));
            assertEquals(0, query.get().intValue());
            assertEquals(24, mutation.get().intValue());
        } finally {
            pool.shutdownNow();
        }
    }

    private static int encodeAfterBarrier(boolean mutate, CyclicBarrier ready) throws Exception {
        ObTableAbstractOperationRequest request = request(mutate);
        request.setServerCanRetry(mutate);
        request.setNeedTabletId(mutate);
        ready.await(5, TimeUnit.SECONDS);
        byte[] bytes = request.encode();
        return bytes[bytes.length - 2];
    }

    @Test
    public void streamsCopyFlagsBeforeChoosingTabletId() throws Exception {
        ObTableServerCapacity capacity = new ObTableServerCapacity();
        capacity.recordLogin(HIGH, 1);
        ObTableClient client = new ObTableClient() {
            @Override
            public ObTableServerCapacity getServerCapacity() {
                return capacity;
            }
        };
        ObTableQueryRequest[] sent = new ObTableQueryRequest[2];
        ObTableClientQueryStreamResult sync = new ObTableClientQueryStreamResult() {
            @Override
            protected ObTableQueryResult execute(ObPair<Long, ObTableParam> part, ObPayload request) {
                sent[0] = (ObTableQueryRequest) request;
                return null;
            }
        };
        ObTableClientQueryAsyncStreamResult async = new ObTableClientQueryAsyncStreamResult() {
            @Override
            protected ObTableQueryAsyncResult executeAsync(ObPair<Long, ObTableParam> part, ObPayload request) {
                sent[1] = ((ObTableQueryAsyncRequest) request).getObTableQueryRequest();
                return null;
            }
        };
        for (AbstractQueryStreamResult stream : new AbstractQueryStreamResult[] { sync, async }) {
            stream.setClient(client);
            stream.setOperationTimeout(1000);
            stream.setTableQuery(new ObTableQuery());
            stream.setOptionFlags(24);
            stream.setExpectant(new HashMap<>(Collections.singletonMap(1L,
                new ObPair<>(1L, new ObTableParam(null, 2L, 3L)))));
            stream.init();
        }
        for (ObTableQueryRequest request : sent) {
            assertEquals(24, request.getOptionFlags());
            assertEquals(3L, request.getPartitionId());
        }
    }

    @Test
    public void asyncUsesNestedFlagsRegardlessOfSetterOrder() {
        for (boolean attachFirst : new boolean[] { true, false }) {
            for (boolean retry : new boolean[] { true, false }) {
                ObTableQueryRequest inner = (ObTableQueryRequest) request(false);
                inner.setNeedTabletId(true);
                inner.setServerCanRetry(!retry);
                ObTableQueryAsyncRequest async = new ObTableQueryAsyncRequest();
                if (attachFirst) {
                    async.setObTableQueryRequest(inner);
                }
                async.setServerCanRetry(retry);
                if (!attachFirst) {
                    async.setObTableQueryRequest(inner);
                }
                async.setWireVersion(HIGH);
                ObTableQueryAsyncRequest decoded = new ObTableQueryAsyncRequest();
                decoded.setWireVersion(HIGH);
                decoded.decode(Unpooled.wrappedBuffer(async.encode()));
                int expected = retry ? 0x18 : 0x10;
                assertEquals(expected, decoded.getOptionFlags());
                assertEquals(expected, inner.getOptionFlags());
            }
        }
    }

    @Test
    public void asyncReplacesOnlyExplicitOptionsWhenReusingWrapper() {
        ObTableQueryAsyncRequest async = new ObTableQueryAsyncRequest();
        ObTableQueryRequest first = (ObTableQueryRequest) request(false);
        first.setNeedTabletId(true);
        async.setObTableQueryRequest(first);
        async.setServerCanRetry(true);
        ObTableQueryRequest second = (ObTableQueryRequest) request(false);
        second.setOptionFlags(0x40);
        async.setObTableQueryRequest(second);
        assertEquals(0x48, second.getOptionFlags());
        async.setOptionFlags(0);
        async.setObTableQueryRequest(first);
        assertEquals(0, first.getOptionFlags());
    }

    @Test
    public void batchAndPutFlagsStayLocal() {
        ObTableBatchOperationRequest batch = new ObTableBatchOperationRequest();
        batch.setBatchOpReturnOneResult(true);
        ObTableOperationRequest put = new ObTableOperationRequest();
        put.setOptionFlag(ObTableOptionFlag.USE_PUT);
        put.setServerCanRetry(true);
        assertEquals(4, batch.getOptionFlags());
        assertEquals(10, put.getOptionFlags());
        assertEquals(0, new ObTableBatchOperationRequest().getOptionFlags());
        assertEquals(2, ObTableOptionFlag.USE_PUT.getValue());
        batch.setBatchOpReturnOneResult(false);
        assertEquals(0, batch.getOptionFlags());
    }

    @Test
    public void explicitLegacyOptionsAreSnapshottedAndDefaultsStayIsolated() throws Exception {
        ObTableOptionFlag flag = ObTableOptionFlag.DEFAULT;
        // setUsePut(false) does not clear the legacy bit. Restore the singleton even on failure.
        Field value = ObTableOptionFlag.class.getDeclaredField("value");
        value.setAccessible(true);
        int original = flag.getValue();
        try {
            flag.setUsePut(true);
            ObTableOperationRequest explicit = operationRequest();
            explicit.setOptionFlag(flag);
            flag.setServerCanRetry(true);
            assertEquals(0x02, encodedOptions(explicit));
            assertEquals(0, encodedOptions(operationRequest()));

            int[] sent = new int[1];
            ObTable table = new ObTable() {
                @Override
                public ObPayload execute(ObPayload payload) {
                    sent[0] = encodedOptions((ObTableOperationRequest) payload);
                    ObTableOperationResult result = new ObTableOperationResult();
                    result.getHeader().setMsg(new byte[0]);
                    return result;
                }
            };
            Field initialized = ObTable.class.getDeclaredField("initialized");
            initialized.setAccessible(true);
            initialized.setBoolean(table, true);
            Object[] keys = { 1L };
            String[] columns = { "c" };
            Object[] values = { 2L };
            table.execute("t", ObTableOperationType.INSERT_OR_UPDATE, keys, columns, values, flag, false, true);
            assertEquals(0x0a, sent[0]);
            table.insertOrUpdate("t", keys, columns, values);
            assertEquals(0, sent[0]);
        } finally {
            value.setInt(flag, original);
        }
    }

    @Test
    public void legacyOptionsUseOriginalMasksEvenWhenConstantsAreModified() throws Exception {
        ObTableOptionFlag put = ObTableOptionFlag.USE_PUT;
        ObTableOptionFlag retry = ObTableOptionFlag.SERVER_CAN_RETRY;
        ObTableOptionFlag flags = ObTableOptionFlag.DEFAULT;
        Field value = ObTableOptionFlag.class.getDeclaredField("value");
        value.setAccessible(true);
        int original = flags.getValue();
        int originalPut = put.getValue();
        int originalRetry = retry.getValue();
        try {
            put.setNeedTabletId(true);
            retry.setUsePut(true);
            flags.setUsePut(true);
            ObTableOperationRequest request = operationRequest();
            request.setOptionFlag(flags);
            assertEquals(0x02, encodedOptions(request));
            assertFalse(flags.isServerCanRetry());
            flags.setServerCanRetry(true);
            flags.setServerCanRetry(false);
            assertEquals(0x02, flags.getValue());
        } finally {
            value.setInt(flags, original);
            value.setInt(put, originalPut);
            value.setInt(retry, originalRetry);
        }
    }

    private static ObTableOperationRequest operationRequest() {
        return ObTableOperationRequest.getInstance("t", ObTableOperationType.INSERT_OR_UPDATE,
            new Object[] { 1L }, new String[] { "c" }, new Object[] { 2L }, 1000);
    }

    private static int encodedOptions(ObTableOperationRequest request) {
        request.setWireVersion(HIGH);
        byte[] bytes = request.encode();
        return bytes[bytes.length - 3] & 0xff;
    }

    private static ObTableLSOperation scanOperation() {
        ObTableSingleOp op = new ObTableSingleOp();
        op.setSingleOpType(ObTableOperationType.SCAN);
        op.getQuery().sethTableFilter(new ObHTableFilter());
        op.getQuery().addSelectColumn("q");
        op.getQuery().adjustScanRangeColumns(Collections.emptyMap());
        ObTableTabletOp tablet = new ObTableTabletOp();
        tablet.getSingleOperations().add(op);
        ObTableLSOperation ls = new ObTableLSOperation();
        ls.setTableName("t");
        ls.addTabletOperation(tablet);
        return ls;
    }

    @Test
    public void lsVersionBeforeOperationOverridesConflictingGlobalVersion() {
        long original = ObGlobal.OB_VERSION;
        try {
            for (ObVersionInfo version : new ObVersionInfo[] { HIGH, LOW }) {
                ObGlobal.OB_VERSION = (version == HIGH ? LOW : HIGH).getServerVersion();
                ObTableLSOpRequest expected = new ObTableLSOpRequest();
                expected.setLsOperation(scanOperation());
                expected.setWireVersion(version);

                ObTableLSOpRequest actual = new ObTableLSOpRequest();
                actual.setWireVersion(version);
                ObTableLSOperation operation = scanOperation();
                operation.getPayloadSize();
                actual.setLsOperation(operation);
                assertArrayEquals(expected.encode(), actual.encode());
            }
        } finally {
            ObGlobal.OB_VERSION = original;
        }
    }

    @Test
    public void lsVersionAppliesToTabletsAddedAfterBinding() {
        ObTableLSOpRequest expected = new ObTableLSOpRequest();
        expected.setLsOperation(scanOperation());
        expected.setWireVersion(HIGH);
        byte[] bytes = expected.encode();
        for (boolean viaRequest : new boolean[] { true, false }) {
            for (boolean sizeRequest : new boolean[] { false, true }) {
                ObTableLSOpRequest request = new ObTableLSOpRequest();
                request.setWireVersion(HIGH);
                ObTableLSOperation operation = new ObTableLSOperation();
                operation.setTableName("t");
                request.setLsOperation(operation);
                long emptySize = operation.getPayloadSize();
                if (sizeRequest) {
                    request.getPayloadSize();
                }

                ObTableTabletOp tablet = scanOperation().getTabletOperations().get(0);
                tablet.getSingleOperations().get(0).getQuery().setVersionInfo(LOW);
                tablet.getPayloadSize();
                if (viaRequest) {
                    request.addTabletOperation(tablet);
                } else {
                    operation.addTabletOperation(tablet);
                }
                assertTrue(operation.getPayloadSize() > emptySize);
                assertEquals(bytes.length, request.getPayloadSize());
                assertArrayEquals(bytes, request.encode());
            }
        }
    }

    @Test
    public void rawLsRequestRebindsNestedQueriesAndCachedSizes() {
        ObTableLSOpRequest request = new ObTableLSOpRequest();
        request.setLsOperation(scanOperation());
        request.setWireVersion(LOW);
        byte[] low = request.encode();
        request.setWireVersion(HIGH);
        assertTrue(request.encode().length > low.length);
        request.setWireVersion(LOW);
        assertArrayEquals(low, request.encode());
    }
}
