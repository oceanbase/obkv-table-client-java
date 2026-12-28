package com.alipay.oceanbase.rpc.location.model;

import com.alipay.oceanbase.rpc.ObGlobal;
import com.alipay.oceanbase.rpc.ObTableClient;
import com.alipay.oceanbase.rpc.ObVersionInfo;
import com.alipay.oceanbase.rpc.bolt.transport.ObPacketFactory;
import com.alipay.oceanbase.rpc.bolt.transport.ObTableConnection;
import com.alipay.oceanbase.rpc.bolt.transport.ObTableRemoting;
import com.alipay.oceanbase.rpc.exception.FeatureNotSupportedException;
import com.alipay.oceanbase.rpc.exception.ObTableServerConnectException;
import com.alipay.oceanbase.rpc.location.LocationUtil;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.ObTableSingleOpQuery;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query.ObHTableFilter;
import com.alipay.oceanbase.rpc.protocol.payload.ObPayload;
import com.alipay.oceanbase.rpc.protocol.payload.impl.login.ObTableLoginRequest;
import com.alipay.oceanbase.rpc.protocol.payload.impl.login.ObTableLoginResult;
import com.alipay.oceanbase.rpc.table.ObTable;
import com.alipay.oceanbase.rpc.table.ObTableClientType;
import com.alipay.oceanbase.rpc.util.ObByteBuf;
import com.alipay.oceanbase.rpc.util.ObBytesString;
import org.junit.After;
import org.junit.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

public class ClusterVersionIsolationTest {
    private static final String HIGH = "OceanBase 4.4.2.0 + Obproxy 4.3.6.0";
    private static final String LOW = "OceanBase_CE 4.2.5.5";
    private final long server = ObGlobal.OB_VERSION;
    private final long proxy = ObGlobal.OB_PROXY_VERSION;

    @After
    public void restoreLegacyVersion() {
        ObGlobal.OB_VERSION = server;
        ObGlobal.OB_PROXY_VERSION = proxy;
    }

    // Replace the transport only. Run the production login and ODP table selection.
    static class Target extends OdpInfo {
        final String response;
        final List<ObTableLoginRequest> requests = new ArrayList<>();
        TrackedTable probe;
        boolean failSecondLogin;

        Target(String response) {
            super("localhost", 2883);
            this.response = response;
        }

        @Override
        ObTable buildTable(String tenant, String user, String password, String db, Properties props,
                           Map<String, Object> configs, ObTableClientType type,
                           ObVersionInfo version) throws Exception {
            if (type == ObTableClientType.JAVA_HBASE_CLIENT && failSecondLogin) {
                assertEquals(1, probe.closes);
                throw new IllegalStateException("second login failed");
            }
            TrackedTable table = login(type, version, response, true, requests);
            if (probe == null) {
                probe = table;
            }
            return table;
        }

        Target connect() throws Exception {
            buildOdpTable("tenant", "user", "", "db", ObTableClient.RunningMode.HBASE,
                new Properties(), null);
            return this;
        }
    }

    private static class TrackedTable extends ObTable {
        int closes;

        @Override
        public void close() {
            closes++;
            super.close();
        }
    }

    private static TrackedTable login(ObTableClientType type, ObVersionInfo version, String response,
                                 boolean odp, List<ObTableLoginRequest> requests) throws Exception {
        ObTableLoginResult result = new ObTableLoginResult();
        result.setCredential(new ObBytesString("test"));
        result.setServerVersion(response);
        result.setServerCapabilities(1);
        TrackedTable table = loginTarget(type, version, result, requests);
        connect(table, odp);
        return table;
    }

    private static TrackedTable loginTarget(ObTableClientType type, ObVersionInfo version,
                                       ObTableLoginResult result, List<ObTableLoginRequest> requests) {
        ObTableRemoting transport = new ObTableRemoting(null) {
            @Override
            public ObPayload invokeSync(ObTableConnection connection, ObPayload payload, int timeout) {
                requests.add((ObTableLoginRequest) payload);
                return result;
            }
        };
        TrackedTable table = new TrackedTable() {
            @Override
            public ObTableRemoting getRealClient() {
                return transport;
            }
        };
        table.setPassword("");
        table.setClientType(type);
        table.setObTableLoginTryTimes(1);
        table.getServerCapacity().recordLogin(version, 0);
        return table;
    }

    private static void connect(ObTable table, boolean odp) throws Exception {
        Method login = ObTableConnection.class.getDeclaredMethod("login");
        login.setAccessible(true);
        login.invoke(new ObTableConnection(table, odp));
    }

    @Test
    public void ordinaryOdpPoolKeepsVersionAndUsesLatestLoginFlags() throws Exception {
        List<ObTableLoginRequest> requests = new ArrayList<>();
        ObTableLoginResult result = new ObTableLoginResult();
        result.setCredential(new ObBytesString("test"));
        ObTable table = loginTarget(ObTableClientType.JAVA_TABLE_CLIENT, ObVersionInfo.UNKNOWN,
            result, requests);
        String[] responses = { HIGH, null, "", "  ", LOW, "unknown", "OceanBase 4.4.2.0",
                               "OceanBase 4.4.2.1 + Obproxy 4.3.6.1" };
        ObVersionInfo expected = LocationUtil.parseLoginVersion(HIGH);
        for (int i = 0; i < responses.length; i++) {
            result.setServerVersion(responses[i]);
            int flags = i % 4;
            result.setServerCapabilities(flags);
            connect(table, true);
            assertEquals(i == 0, requests.get(i).isVersionProbe());
            assertEquals(i != 0, requests.get(i).getAllowDistributeCapability());
            assertEquals(flags, table.getServerCapacity().getFlags());
            assertEquals((flags & 1) != 0, table.getServerCapacity().isSupportDistributedExecute());
            assertEquals(expected, table.getVersionInfo());
        }
    }

    private void check(Target high, Target low) {
        assertEquals(2, high.requests.size());
        assertEquals(LocationUtil.parseLoginVersion(HIGH), high.getObTable().getVersionInfo());
        assertTrue(high.requests.get(0).isVersionProbe());
        assertFalse(high.requests.get(1).isVersionProbe());
        assertEquals(1, low.requests.size());
        assertTrue(low.requests.get(0).isVersionProbe());
        assertEquals(2, high.requests.get(0).getClientType());
        assertFalse(high.requests.get(0).getAllowDistributeCapability());
        assertEquals(3, high.requests.get(1).getClientType());
        assertTrue(high.requests.get(1).getAllowDistributeCapability());
        assertTrue(high.getObTable().getServerCapacity().isSupportDistributedExecute());
        assertEquals(2, low.requests.get(0).getClientType());
        assertFalse(low.requests.get(0).getAllowDistributeCapability());
        assertEquals(0, low.getObTable().getVersionInfo().getProxyVersion());
        assertFalse(low.getObTable().getServerCapacity().isSupportDistributedExecute());
        assertSame(low.probe, low.getObTable());
        assertNotSame(high.probe, high.getObTable());
        assertEquals(1, high.probe.closes);
        assertEquals(0, low.probe.closes);
    }

    @Test
    public void failedSecondLoginDoesNotRetainProbe() {
        Target target = new Target(HIGH);
        target.failSecondLogin = true;
        assertThrows(IllegalStateException.class, target::connect);
        assertNull(target.getObTable());
        assertEquals(1, target.probe.closes);
    }

    @Test
    public void normalOdpKeepsFirstPoolEvenOnHighVersion() throws Exception {
        Target target = new Target(HIGH);
        target.buildOdpTable("tenant", "user", "", "db", ObTableClient.RunningMode.NORMAL,
            new Properties(), null);
        assertSame(target.probe, target.getObTable());
        assertEquals(0, target.probe.closes);
        assertEquals(1, target.requests.size());
        assertFalse(target.requests.get(0).getAllowDistributeCapability());
    }

    @Test
    public void missingVersionIsUnknownAtApiBoundaries() {
        ObGlobal.OB_VERSION = 0;
        ObGlobal.initializeLegacyVersion(null);
        assertEquals(0, ObGlobal.OB_VERSION);
        ObTable table = new ObTable();
        table.getServerCapacity().recordLogin(null, 1);
        assertSame(ObVersionInfo.UNKNOWN, table.getVersionInfo());
        assertFalse(table.getServerCapacity().isSupportDistributedExecute());
        ObVersionInfo high = LocationUtil.parseLoginVersion(HIGH);
        table.getServerCapacity().recordLogin(high, 1);
        table.getServerCapacity().recordLogin(null, 0);
        assertSame(high, table.getVersionInfo());
        assertFalse(table.getServerCapacity().isSupportDistributedExecute());
    }

    @Test
    public void flagUpdatesPreserveFirstKnownVersion() {
        ObTable table = new ObTable();
        table.setServerCapacity(1);
        assertFalse(table.getServerCapacity().isSupportDistributedExecute());

        ObVersionInfo high = LocationUtil.parseLoginVersion(HIGH);
        table.getServerCapacity().recordLogin(high, 0);
        assertFalse(table.getServerCapacity().isSupportDistributedExecute());
        table.setServerCapacity(1);
        assertTrue(table.getServerCapacity().isSupportDistributedExecute());

        table.getServerCapacity().recordLogin(LocationUtil.parseLoginVersion(LOW), 2);
        assertSame(high, table.getVersionInfo());
        assertEquals(2, table.getServerCapacity().getFlags());
        assertFalse(table.getServerCapacity().isSupportDistributedExecute());
    }

    @Test
    public void versionValueIncludesServerAndProxy() {
        ObVersionInfo high = LocationUtil.parseLoginVersion(HIGH);
        ObVersionInfo copy = new ObVersionInfo(high.getServerVersion(), high.getProxyVersion());
        assertEquals(high, copy);
        assertEquals(high.hashCode(), copy.hashCode());
        assertNotEquals(high, new ObVersionInfo(high.getServerVersion(), 0));
        assertNotEquals(high, new ObVersionInfo(0, high.getProxyVersion()));
        assertTrue(high.toString().contains("4.4.2.0"));
        assertTrue(high.toString().contains("4.3.6.0"));
    }

    @Test
    public void factoryUsesRequestFlagWithoutChangingLoginPayload() throws Exception {
        ObGlobal.OB_VERSION = ObGlobal.OB_VERSION_4_4_2_0;
        ObTableLoginRequest request = new Target(LOW).connect().requests.get(0);
        ObPacketFactory factory = new ObPacketFactory(false);
        byte[] body = request.encode();
        byte[] probe = factory.createRequestCommand(request).getPacketContent();
        request.setVersionProbe(false);
        byte[] negotiated = factory.createRequestCommand(request).getPacketContent();
        assertArrayEquals(body, request.encode());
        // First login uses the compatible header. Subsequent logins use the 4.x header.
        assertEquals(128, probe[4] & 0xff);
        assertEquals(184, negotiated[4] & 0xff);
        for (byte[] packet : new byte[][] { probe, negotiated }) {
            int headerLength = packet[4] & 0xff;
            assertEquals(headerLength + body.length, packet.length);
            assertArrayEquals(body, java.util.Arrays.copyOfRange(packet, headerLength, packet.length));
        }
    }

    @Test
    public void missingProbeVersionRetriesWithoutBorrowingLegacyVersion() throws Exception {
        ObGlobal.OB_VERSION = ObGlobal.OB_VERSION_4_4_2_0;
        List<ObTableLoginRequest> requests = new ArrayList<>();
        ObTableLoginResult result = new ObTableLoginResult() {
            @Override
            public String getServerVersion() {
                return requests.size() == 1 ? "" : LOW;
            }
        };
        result.setCredential(new ObBytesString("test"));
        ObTable table = loginTarget(ObTableClientType.JAVA_TABLE_CLIENT, ObVersionInfo.UNKNOWN,
            result, requests);
        table.setObTableLoginTryTimes(3);
        connect(table, true);
        assertEquals(2, requests.size());
        assertTrue(requests.get(1).isVersionProbe());
        assertFalse(requests.get(1).getAllowDistributeCapability());
        assertEquals(ObGlobal.calcVersion(4, 2, 5, 5), table.getVersionInfo().getServerVersion());
    }

    @Test
    public void missingProbeVersionExhaustsRetriesButInvalidVersionFailsFast() {
        ObGlobal.OB_VERSION = ObGlobal.OB_VERSION_4_4_2_0;
        for (String response : new String[] { null, "", "unknown" }) {
            List<ObTableLoginRequest> requests = new ArrayList<>();
            ObTableLoginResult result = new ObTableLoginResult();
            result.setCredential(new ObBytesString("test"));
            result.setServerVersion(response);
            result.setServerCapabilities(1);
            ObTable table = loginTarget(ObTableClientType.JAVA_TABLE_CLIENT, ObVersionInfo.UNKNOWN,
                result, requests);
            table.setObTableLoginTryTimes(3);
            InvocationTargetException error = assertThrows(InvocationTargetException.class,
                () -> connect(table, true));
            if ("unknown".equals(response)) {
                assertTrue(error.getCause() instanceof FeatureNotSupportedException);
                assertEquals(1, requests.size());
            } else {
                assertTrue(error.getCause() instanceof ObTableServerConnectException);
                assertEquals(3, requests.size());
            }
            assertSame(ObVersionInfo.UNKNOWN, table.getVersionInfo());
            assertEquals(0, table.getServerCapacity().getFlags());
        }
    }

    @Test
    public void changingQueryVersionInvalidatesCachedSize() {
        ObTableSingleOpQuery query = new ObTableSingleOpQuery();
        query.sethTableFilter(new ObHTableFilter());
        query.adjustScanRangeColumns(Collections.emptyMap());
        ObGlobal.OB_VERSION = ObGlobal.OB_VERSION_4_4_1_0;
        byte[] standalone = query.encode();
        ObByteBuf standaloneBuf = new ObByteBuf(standalone.length);
        query.encode(standaloneBuf);
        assertEquals(standalone.length, standaloneBuf.pos);
        assertArrayEquals(standalone, standaloneBuf.bytes);
        query.setVersionInfo(ObVersionInfo.UNKNOWN);
        byte[] original = query.encode();
        query.setVersionInfo(LocationUtil.parseLoginVersion(HIGH));
        assertTrue(query.getPayloadSize() > original.length);
        byte[] extended = query.encode();
        assertArrayEquals(standalone, extended);
        ObByteBuf buf = new ObByteBuf(extended.length);
        query.encode(buf);
        assertEquals(extended.length, buf.pos);
        assertArrayEquals(extended, buf.bytes);
        query.setVersionInfo(null);
        assertArrayEquals(original, query.encode());
    }

    @Test
    public void bothOrders() throws Exception {
        ObGlobal.OB_VERSION = 0;
        check(new Target(HIGH).connect(), new Target(LOW).connect());
        ObGlobal.OB_VERSION = 0;
        Target low = new Target(LOW).connect();
        check(new Target(HIGH).connect(), low);
    }

    @Test
    public void concurrentTargets() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CyclicBarrier start = new CyclicBarrier(2);
            Future<Target> high = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return new Target(HIGH).connect();
            });
            Future<Target> low = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return new Target(LOW).connect();
            });
            check(high.get(10, TimeUnit.SECONDS), low.get(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void directUsesSqlVersionEvenAfterProxyLogin() throws Exception {
        new Target(HIGH).connect();
        for (long server : new long[] { ObGlobal.OB_VERSION_4_3_5_1,
                                       ObGlobal.OB_VERSION_4_3_5_2, ObGlobal.OB_VERSION_4_4_2_0 }) {
            ObVersionInfo sql = new ObVersionInfo(server, 0);
            ObTableClient client = new ObTableClient() {
                @Override
                public ObVersionInfo getVersionInfo() {
                    return sql;
                }
            };
            List<ObTableLoginRequest> requests = new ArrayList<>();
            ObTable table = login(client.getClientType(ObTableClient.RunningMode.HBASE),
                sql, "", false, requests);
            assertSame(sql, table.getVersionInfo());
            assertFalse(requests.get(0).isVersionProbe());
            assertEquals(server >= ObGlobal.OB_VERSION_4_3_5_2 ? 3 : 2, requests.get(0).getClientType());
            assertEquals(server >= ObGlobal.OB_VERSION_4_4_1_0, requests.get(0).getAllowDistributeCapability());
        }
    }
}
