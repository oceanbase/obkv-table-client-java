package com.alipay.oceanbase.rpc.protocol.payload.impl.execute;

import com.alipay.oceanbase.rpc.ObGlobal;
import com.alipay.oceanbase.rpc.ObVersionInfo;
import com.alipay.oceanbase.rpc.location.model.partition.ObPartFuncType;
import com.alipay.oceanbase.rpc.protocol.payload.impl.ObCollationType;
import com.alipay.oceanbase.rpc.protocol.payload.impl.ObRowKey;
import com.alipay.oceanbase.rpc.protocol.payload.impl.ObTableSerialUtil;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.mutate.ObTableQueryAndMutate;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.mutate.ObTableQueryAndMutateRequest;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query.ObNewRange;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query.ObTableQuery;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query.ObTableQueryRequest;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.syncquery.ObTableQueryAsyncRequest;
import com.alipay.oceanbase.rpc.util.ObByteBuf;
import com.alipay.oceanbase.rpc.util.ObBytesString;
import com.alipay.oceanbase.rpc.util.ObHashUtils;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.Base64;
import java.util.Collections;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

/** Golden bytes from obkv-table-client 2.5.0 after negotiating OceanBase 4.2.5.5. */
public class TargetWireCompatibilityTest {
    private static final ObVersionInfo V2 = new ObVersionInfo(
        ObGlobal.calcVersion(2, (short) 2, (byte) 77, (byte) 0), 0);
    private static final ObVersionInfo V4 = new ObVersionInfo(ObGlobal.OB_VERSION_4_2_5_2, 0);

    private long originalVersion;

    @Before
    public void clearLegacyVersion() {
        originalVersion = ObGlobal.OB_VERSION;
        ObGlobal.OB_VERSION = 0;
    }

    @After
    public void restoreLegacyVersion() {
        ObGlobal.OB_VERSION = originalVersion;
    }

    @Test
    public void requestsFollowTargetAcrossRebinding() {
        ObNewRange range = new ObNewRange();
        range.setStartKey(ObRowKey.getInstance(1L));
        range.setEndKey(ObRowKey.getInstance(64L));
        range.setTableId(200);
        range.setFlag(129);
        assertArrayEquals(Base64.getDecoder().decode(
            "yAEDAQUFPwoBAQUFPwpAgQE="), range.encodeWithVersion(V4));
        assertArrayEquals(Base64.getDecoder().decode(
            "yAEDAQQBAQRAgQE="), ObTableSerialUtil.encode(range, V4));

        ObTableOperation operation = ObTableOperation.getInstance(ObTableOperationType.INSERT,
            new Object[] {1L}, new String[] {"c"}, new Object[] {2L});
        ObTableOperationRequest request = new ObTableOperationRequest();
        request.setCredential(new ObBytesString("login"));
        request.setTableName("t");
        request.setTableId(200);
        request.setPartitionId(0x0102030405060708L);
        request.setTableOperation(operation);
        request.setWireVersion(V4);
        assertArrayEquals(Base64.getDecoder().decode(
            "AS0FbG9naW4AAXQAyAEBAgMEBQYHCAEBEgEBDwEFBT8KAQEBYwAFBT8KAgAAAAA="), request.encode());

        ObTableBatchOperation batch = new ObTableBatchOperation();
        batch.addTableOperation(operation);
        ObTableBatchOperationRequest batchRequest = new ObTableBatchOperationRequest();
        batchRequest.setTableName("t");
        batchRequest.setTableId(200);
        batchRequest.setPartitionId(1);
        batchRequest.setBatchOperation(batch);
        batchRequest.setWireVersion(V4);
        assertArrayEquals(Base64.getDecoder().decode(
            "AS8AAAF0AMgBAQEYAQESAQEPAQUFPwoBAQFjAAUFPwoCAAEBAAAAAAAAAAAAAAABAA=="), batchRequest.encode());

        ObTableQuery query = new ObTableQuery();
        query.addKeyRange(range);
        query.addSelectColumn("c");
        ObTableQueryRequest queryRequest = new ObTableQueryRequest();
        queryRequest.setTableName("t");
        queryRequest.setTableId(200);
        queryRequest.setPartitionId(1);
        queryRequest.setTableQuery(query);
        queryRequest.setWireVersion(V4);
        assertArrayEquals(Base64.getDecoder().decode(
            "AUwAAAF0AMgBAAAAAAAAAAEBAAE3AcgBAwEFBT8KAQEFBT8KQIEBAQFjAAAA/////w8AAQAA/////w//////"
            + "//////8BAQAAAAEAAAAA"), queryRequest.encode());

        ObTableQueryAndMutate mutate = new ObTableQueryAndMutate();
        mutate.setTableQuery(query);
        mutate.setMutations(batch);
        ObTableQueryAndMutateRequest mutation = new ObTableQueryAndMutateRequest();
        mutation.setTableName("t");
        mutation.setTableId(200);
        mutation.setPartitionId(1);
        mutation.setTableQueryAndMutate(mutate);
        mutation.setWireVersion(V4);
        assertArrayEquals(Base64.getDecoder().decode(
            "AWoAAAF0AMgBAAAAAAAAAAEBAVUBNwHIAQMBBQU/CgEBBQU/CkCBAQEBYwAAAP////8PAAEAAP////8P////"
            + "////////AQEAAAABAAABGAEBEgEBDwEFBT8KAQEBYwAFBT8KAgABAQAAAgAA"), mutation.encode());
        ObTableQueryAsyncRequest async = new ObTableQueryAsyncRequest();
        async.setObTableQueryRequest(queryRequest);
        async.setWireVersion(V4);
        byte[] asyncV4 = async.encode();
        byte[] mutationV4 = mutation.encode();
        byte[] queryV4 = queryRequest.encode();

        ObGlobal.OB_VERSION = V4.getServerVersion();
        request.setWireVersion(V2);
        batchRequest.setWireVersion(V2);
        async.setWireVersion(V2);
        mutation.setWireVersion(V2);
        // Reference bytes from the pre-change encoder with the legacy major version.
        assertArrayEquals(Base64.getDecoder().decode(
            "AS4FbG9naW4AAXQAyAGIjpiowOCAgQEBARIBAQ8BBQU/CgEBAWMABQU/CgIAAAAA"), request.encode());
        assertArrayEquals(Base64.getDecoder().decode(
            "ASgAAAF0AMgBAQEYAQESAQEPAQUFPwoBAQFjAAUFPwoCAAEBAAAAAAEA"), batchRequest.encode());
        // Seven fewer ID bytes, two fewer range bytes and no v4 request suffix.
        assertEquals(queryV4.length - 11, queryRequest.encode().length);
        assertEquals(asyncV4.length - 11, async.encode().length);
        assertEquals(mutationV4.length - 12, mutation.encode().length);
        ObTableQueryAsyncRequest decoded = new ObTableQueryAsyncRequest();
        decoded.setWireVersion(V2);
        ByteBuf input = Unpooled.wrappedBuffer(async.encode());
        decoded.decode(input);
        assertEquals(0, input.readableBytes());
        assertEquals(1, decoded.getObTableQueryRequest().getPartitionId());
        assertEquals(0, decoded.getObTableQueryRequest().getTableQuery().getKeyRanges().get(0).getFlag());

        ObGlobal.OB_VERSION = V2.getServerVersion();
        async.setWireVersion(V4);
        mutation.setWireVersion(V4);
        assertArrayEquals(asyncV4, async.encode());
        assertArrayEquals(mutationV4, mutation.encode());
        input = Unpooled.wrappedBuffer(asyncV4);
        ObTableQueryAsyncRequest decodedV4 = new ObTableQueryAsyncRequest();
        decodedV4.setWireVersion(V4);
        decodedV4.decode(input);
        assertEquals(0, input.readableBytes());
        assertEquals(129, decodedV4.getObTableQueryRequest().getTableQuery().getKeyRanges().get(0).getFlag());
    }

    @Test
    public void rangeCodecsConsumeExactlyOneRange() {
        ObNewRange range = new ObNewRange();
        range.setStartKey(ObRowKey.getInstance(1L));
        range.setEndKey(ObRowKey.getInstance(64L));
        range.setTableId(200);
        range.setFlag(129);
        ObNewRange decoded = new ObNewRange();
        // A null target uses the standalone codec default (V4 here).
        for (ObVersionInfo version : new ObVersionInfo[] { V4, V2, null }) {
            ObGlobal.OB_VERSION = version == V4 ? V2.getServerVersion() : V4.getServerVersion();
            for (boolean compact : new boolean[] { false, true }) {
                int size = compact ? ObTableSerialUtil.getEncodedSize(range, version)
                        : range.getEncodedSize(version);
                ObByteBuf out = new ObByteBuf(size);
                byte[] bytes;
                if (compact) {
                    ObTableSerialUtil.encode(out, range, version);
                    bytes = ObTableSerialUtil.encode(range, version);
                } else {
                    range.encode(out, version);
                    bytes = range.encodeWithVersion(version);
                }
                assertEquals(size, out.pos);
                assertArrayEquals(bytes, out.bytes);
                ByteBuf input = Unpooled.wrappedBuffer(bytes);
                decoded.setFlag(99);
                if (compact) {
                    ObTableSerialUtil.decode(input, decoded, version);
                } else {
                    decoded.decode(input, version);
                }
                assertEquals(0, input.readableBytes());
                assertEquals(version != V2 ? 129 : 0, decoded.getFlag());
            }
        }
        ObGlobal.OB_VERSION = V2.getServerVersion();
        assertArrayEquals(Base64.getDecoder().decode("yAEDAQUFPwoBAQUFPwpA"), range.encode());
        assertArrayEquals(Base64.getDecoder().decode("yAEDAQQBAQRA"), ObTableSerialUtil.encode(range));
    }

    @Test
    public void compactQueryRecomputesCachedRangeSizeAfterRebinding() {
        ObTableSingleOpQuery query = new ObTableSingleOpQuery();
        query.adjustScanRangeColumns(Collections.singletonMap("k", 0L));
        ObNewRange range = new ObNewRange();
        range.setStartKey(ObRowKey.getInstance(1L));
        range.setEndKey(ObRowKey.getInstance(64L));
        range.setFlag(129);
        query.addScanRange(range);
        query.setVersionInfo(V2);
        byte[] legacy = query.encode();
        query.setVersionInfo(V4);
        byte[] modern = query.encode();
        assertEquals(legacy.length + 2, modern.length);
        ObByteBuf output = new ObByteBuf(modern.length);
        query.encode(output);
        assertArrayEquals(modern, output.bytes);
        query.setVersionInfo(V2);
        assertArrayEquals(legacy, query.encode());
    }

    @Test
    public void partitionMetadataUsesTabletMappingOnlyForV4() {
        // One hash partition with logical ID 0, tablet 42 and LS 7.
        byte[] bytes = { 1, 33, 1, 2, 3, 1,
            1, 17, 1, 1, 1, 'k', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            1, 1, 6, 0, 42, 7, 0, 0, 0, 0 };
        for (ObVersionInfo version : new ObVersionInfo[] { V2, V4, null }) {
            ObGlobal.OB_VERSION = version == V4 ? V2.getServerVersion() : V4.getServerVersion();
            ByteBuf input = Unpooled.wrappedBuffer(bytes);
            ObFetchPartitionMetaResult result = new ObFetchPartitionMetaResult();
            result.decode(input, version);
            assertEquals(0, input.readableBytes());
            assertEquals(version != V2 ? Long.valueOf(7) : null,
                result.getTableEntry().getPartitionEntry().getTabletLsIdMap().get(42L));
        }
    }

    @Test
    public void moveResponseUsesTargetIdWidth() {
        for (ObVersionInfo version : new ObVersionInfo[] { V2, V4, null }) {
            ObGlobal.OB_VERSION = version == V4 ? V2.getServerVersion() : V4.getServerVersion();
            int extra = version != V2 ? 7 : 0;
            ByteBuf input = Unpooled.buffer();
            try {
                input.writeByte(1).writeByte(18 + extra).writeByte(1).writeByte(15 + extra);
                input.writeByte(5).writeByte(6).writeZero(extra).writeByte(7);
                input.writeBytes(new byte[] { 1, 6, 4, 0, 0, 0, 0, 42, 1, 0, 0, 0, 0 });
                ObTableApiMove move = new ObTableApiMove();
                move.decode(input, version);
                assertEquals(0, input.readableBytes());
                assertEquals(42, move.getReplica().getServer().getPort());
            } finally {
                input.release();
            }
        }
    }

    @Test
    public void keyPartitionUsesTargetHashAndPreservesFunctionOverrides() {
        for (ObCollationType collation : new ObCollationType[] {
            ObCollationType.CS_TYPE_BINARY, ObCollationType.CS_TYPE_UTF8MB4_BIN,
            ObCollationType.CS_TYPE_UTF8MB4_GENERAL_CI }) {
            long expected = collation == ObCollationType.CS_TYPE_UTF8MB4_GENERAL_CI
                ? -8760194321173767485L : 1514781357093891219L;
            long legacy = collation == ObCollationType.CS_TYPE_UTF8MB4_GENERAL_CI
                ? 8624019416877877875L : -5109608483466431645L;
            ObGlobal.OB_VERSION = V2.getServerVersion();
            assertEquals(legacy, ObHashUtils.varcharHash("Key", collation, 0, ObPartFuncType.KEY));
            assertEquals(expected, ObHashUtils.varcharHash("Key", collation, 0, ObPartFuncType.KEY, true));
            ObGlobal.OB_VERSION = V4.getServerVersion();
            assertEquals(legacy, ObHashUtils.varcharHash("Key", collation, 0, ObPartFuncType.KEY, false));
            assertEquals(expected, ObHashUtils.varcharHash("Key", collation, 0, ObPartFuncType.KEY_V3, false));
            assertEquals(expected, ObHashUtils.varcharHash("Key", collation, 0, ObPartFuncType.KEY_IMPLICIT_V2, false));
        }
    }
}
