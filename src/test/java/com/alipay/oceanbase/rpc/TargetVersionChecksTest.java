package com.alipay.oceanbase.rpc;

import com.alipay.oceanbase.rpc.exception.FeatureNotSupportedException;
import com.alipay.oceanbase.rpc.mutation.BatchOperation;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query.ObTableQuery;
import com.alipay.oceanbase.rpc.table.ObTable;
import com.alipay.oceanbase.rpc.table.ObTableClientBatchOpsImpl;
import com.alipay.oceanbase.rpc.table.ObTableClientQueryImpl;
import com.alipay.oceanbase.rpc.table.api.Table;
import org.junit.After;
import org.junit.Test;

import java.lang.reflect.Proxy;

import static org.junit.Assert.*;

public class TargetVersionChecksTest {
    private final long originalVersion = ObGlobal.OB_VERSION;

    @After
    public void restoreLegacyVersion() {
        ObGlobal.OB_VERSION = originalVersion;
    }

    private static ObTableClient client(ObVersionInfo version) {
        return new ObTableClient() {
            @Override
            public ObVersionInfo getVersionInfo() {
                return version;
            }
        };
    }

    @Test
    public void batchUsesCurrentTableOrClient() {
        ObGlobal.OB_VERSION = ObGlobal.OB_VERSION_4_4_2_0;
        ObTable table = new ObTable();
        table.getServerCapacity().recordLogin(new ObVersionInfo(ObGlobal.OB_VERSION_4_2_1_0, 0), 0);
        BatchOperation batch = new BatchOperation(table, "test").setReturnOneResult(true);
        FeatureNotSupportedException error = assertThrows(FeatureNotSupportedException.class,
            batch::execute);
        assertTrue(error.getMessage().contains("4.2.1.0"));

        ObGlobal.OB_VERSION = 0;
        batch.setClient(client(new ObVersionInfo(ObGlobal.OB_VERSION_4_4_2_0, 0)));
        // With a supported version, the empty batch reaches operation validation without an RPC.
        assertThrows(IllegalArgumentException.class, batch::execute);
    }

    @Test
    public void unknownClientsDoNotBorrowGlobalVersion() {
        ObGlobal.OB_VERSION = ObGlobal.OB_VERSION_4_4_2_0;
        Table custom = (Table) Proxy.newProxyInstance(Table.class.getClassLoader(),
            new Class<?>[] { Table.class }, (proxy, method, args) -> {
                throw new AssertionError("Unexpected call: " + method);
            });
        for (Table target : new Table[] { custom, client(null) }) {
            BatchOperation batch = new BatchOperation(target, "test").setReturnOneResult(true);
            assertThrows(FeatureNotSupportedException.class, batch::execute);
        }
    }

    @Test
    public void clusterBatchUsesTargetForReturnOneResult() {
        ObGlobal.OB_VERSION = ObGlobal.OB_VERSION_4_4_2_0;
        ObTableClient old = client(new ObVersionInfo(ObGlobal.OB_VERSION_4_2_1_0, 0));
        ObTableClient mid = client(new ObVersionInfo(ObGlobal.calcVersion(4, 2, 5, 5), 0));
        assertThrows(FeatureNotSupportedException.class, () -> batch(old).preCheck());
        ObGlobal.OB_VERSION = 0;
        batch(mid).preCheck();
    }

    @Test
    public void fullTextChecksTargetAndReportsItsVersion() throws Exception {
        ObGlobal.OB_VERSION = ObGlobal.OB_VERSION_4_4_2_0;
        ObTableClient mid = client(new ObVersionInfo(ObGlobal.calcVersion(4, 2, 5, 5), 0));
        ObTableQuery query = new ObTableQuery();
        query.setIndexName("ft_idx");
        query.setSearchText("oceanbase");
        ObTableClientQueryImpl unsupported = new ObTableClientQueryImpl("test", query, mid);
        FeatureNotSupportedException error = assertThrows(FeatureNotSupportedException.class,
            unsupported::checkArgumentBeforeExec);
        assertTrue(error.getMessage().contains("4.2.5.5"));
        ObGlobal.OB_VERSION = 0;
        ObTableClient high = client(new ObVersionInfo(ObGlobal.OB_VERSION_4_3_5_1, 0));
        new ObTableClientQueryImpl("test", query, high).checkArgumentBeforeExec();
    }

    private static ObClusterTableBatchOps batch(ObTableClient target) {
        ObClusterTableBatchOps batch = new ObClusterTableBatchOps(
            new ObTableClientBatchOpsImpl("test", target));
        batch.insert(new Object[] { 1L }, new String[] { "c" }, new Object[] { 2L });
        batch.setReturnOneResult(true);
        return batch;
    }
}
