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

package com.alipay.oceanbase.rpc.table;

import com.alipay.oceanbase.rpc.ObVersionInfo;

public class ObTableServerCapacity {
    private static final int DISTRIBUTED_EXECUTE = 1 << 0;
    private static final int CAPACITY_MAX        = 1 << 31;

    private volatile ObVersionInfo versionInfo = ObVersionInfo.UNKNOWN;
    private volatile int flags;

    public ObVersionInfo getVersionInfo() {
        return versionInfo;
    }

    // Called only by ObTable.Builder before the first connection is opened.
    void initVersionInfo(ObVersionInfo versionInfo) {
        this.versionInfo = ObVersionInfo.orUnknown(versionInfo);
    }

    /** Keep the first known version and use the latest successful login's flags. */
    public synchronized void recordLogin(ObVersionInfo version, int flags) {
        // Publish the first known version only after its flags are visible.
        this.flags = flags;
        if (versionInfo.getServerVersion() == 0) {
            versionInfo = ObVersionInfo.orUnknown(version);
        }
    }

    public int getFlags() {
        return flags;
    }

    public synchronized void setFlags(int flags) {
        this.flags = flags;
    }

    public boolean isSupportDistributedExecute() {
        return versionInfo.isDistributedExecSupport() && (flags & DISTRIBUTED_EXECUTE) != 0;
    }
}
