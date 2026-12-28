package com.alipay.oceanbase.rpc.direct_load;

import com.alipay.oceanbase.rpc.ObGlobal;
import com.alipay.oceanbase.rpc.ObVersionInfo;
import com.alipay.oceanbase.rpc.direct_load.exception.ObDirectLoadNotSupportedException;
import com.alipay.oceanbase.rpc.table.ObTable;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static org.junit.Assert.*;

public class ObDirectLoadVersionTest {
    private static class Target extends ObDirectLoadConnection {
        final ObVersionInfo detected;
        int probeCloses;
        final List<ObVersionInfo> versions = new ArrayList<>();

        Target(ObDirectLoadConnectionFactory factory, long serverVersion) throws Exception {
            super(factory);
            detected = new ObVersionInfo(serverVersion, 0);
        }

        void start(ObDirectLoadConnectionFactory factory) throws Exception {
            init(new Builder(factory).setServerInfo("localhost", 2882)
                .setLoginInfo("tenant", "user", "", "db").enableParallelWrite(2));
        }

        @Override
        ObTable buildTable(Properties properties, ObVersionInfo version) {
            versions.add(version);
            ObTable table = new ObTable() {
                @Override
                public void close() {
                    if (version == ObVersionInfo.UNKNOWN) {
                        probeCloses++;
                    }
                    super.close();
                }
            };
            table.getServerCapacity().recordLogin(detected, 0);
            return table;
        }

        void checkPool() throws Exception {
            ObTablePool pool = new ObTablePool(this, getLogger(), 1000);
            try {
                pool.init();
                assertEquals(5, versions.size());
                assertSame(ObVersionInfo.UNKNOWN, versions.get(0));
                // Heartbeat, control and both write connections share this target's version.
                for (int i = 1; i < versions.size(); i++) {
                    assertSame(detected, versions.get(i));
                }
            } finally {
                pool.close();
            }
        }
    }

    @Test
    public void unsupportedProtocolStillReleasesProbe() throws Exception {
        ObDirectLoadConnectionFactory factory = new ObDirectLoadConnectionFactory();
        Target target = new Target(factory, ObGlobal.OB_VERSION_4_2_1_0);
        assertThrows(ObDirectLoadNotSupportedException.class, () -> target.start(factory));
        assertEquals(1, target.probeCloses);
    }

    @Test
    public void poolsKeepTheirOwnProbeVersion() throws Exception {
        ObDirectLoadConnectionFactory factory = new ObDirectLoadConnectionFactory();
        Target high = new Target(factory, ObGlobal.OB_VERSION_4_4_2_0);
        Target low = new Target(factory, ObGlobal.calcVersion(4, 2, 5, 5));
        try {
            high.start(factory);
            low.start(factory);
            assertEquals(1, high.probeCloses);
            assertEquals(1, low.probeCloses);
            high.checkPool();
            low.checkPool();
        } finally {
            high.close();
            low.close();
        }
    }
}
