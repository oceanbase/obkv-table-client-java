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

package com.alipay.oceanbase.rpc;

import static com.alipay.oceanbase.rpc.ObGlobal.*;

/** Immutable server and proxy versions from one target. Zero means unknown. */
public final class ObVersionInfo {
    public static final ObVersionInfo UNKNOWN = new ObVersionInfo(0, 0);

    private final long serverVersion;
    private final long proxyVersion;

    public ObVersionInfo(long serverVersion, long proxyVersion) {
        this.serverVersion = serverVersion;
        this.proxyVersion = proxyVersion;
    }

    public static ObVersionInfo orUnknown(ObVersionInfo version) {
        return version == null ? UNKNOWN : version;
    }

    /** Standalone codecs use the legacy version only when the caller omitted a target. */
    public static ObVersionInfo orLegacy(ObVersionInfo version) {
        return version == null ? ObGlobal.legacyVersion() : version;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof ObVersionInfo)) {
            return false;
        }
        ObVersionInfo that = (ObVersionInfo) other;
        return serverVersion == that.serverVersion && proxyVersion == that.proxyVersion;
    }

    @Override
    public int hashCode() {
        return 31 * Long.hashCode(serverVersion) + Long.hashCode(proxyVersion);
    }

    @Override
    public String toString() {
        return "ObVersionInfo{server=" + obVsnString() + ", proxy=" + getObVsnString(proxyVersion) + "}";
    }

    public long getServerVersion() {
        return serverVersion;
    }

    public long getProxyVersion() {
        return proxyVersion;
    }

    public String obVsnString() {
        return getObVsnString(serverVersion);
    }

    public boolean allowDistributeCapability(boolean odp) {
        return serverVersion >= OB_VERSION_4_4_1_0
               && (!odp || proxyVersion >= OB_PROXY_VERSION_4_3_6_0);
    }

    public boolean isV4OrLater() {
        return getObVsnMajor(serverVersion) >= 4;
    }

    public boolean isLsOpSupport() {
        return serverVersion >= OB_VERSION_4_2_3_0 && serverVersion < OB_VERSION_4_3_0_0
               || serverVersion >= OB_VERSION_4_3_4_0;
    }

    public boolean isFtsQuerySupport() {
        return serverVersion >= OB_VERSION_4_3_5_1;
    }

    public boolean isReturnOneResultSupport() {
        return serverVersion >= OB_VERSION_4_2_3_0 && serverVersion < OB_VERSION_4_3_0_0
               || serverVersion >= OB_VERSION_4_3_4_0;
    }

    public boolean isHBaseBatchGetSupport() {
        return serverVersion >= OB_VERSION_4_2_5_2 && serverVersion < OB_VERSION_4_3_0_0
               || serverVersion >= OB_VERSION_4_3_5_1;
    }

    public boolean isHBaseBatchSupport() {
        return serverVersion >= OB_VERSION_4_2_5_2 && serverVersion < OB_VERSION_4_3_0_0
               || serverVersion >= OB_VERSION_4_3_5_0;
    }

    public boolean isSchemaVersionSupport() {
        return serverVersion >= OB_VERSION_4_3_5_2;
    }

    public boolean isDistributedExecSupport() {
        return serverVersion >= OB_VERSION_4_3_5_2;
    }

    public boolean isHBaseAdminSupport() {
        return serverVersion >= OB_VERSION_4_3_5_3 && serverVersion < OB_VERSION_4_4_0_0
                || serverVersion >= OB_VERSION_4_4_1_0;
    }

    public boolean isCellTTLSupport() {
        return serverVersion >= OB_VERSION_4_3_5_1;
    }

    public boolean isHBasePutPerfSupport() {
        return serverVersion >= OB_VERSION_4_4_1_0;
    }

    public boolean isDistributeNeedTabletIdSupport() {
        return serverVersion >= OB_VERSION_4_4_1_0;
    }

    public boolean isMultiFamilyWriteSupport() {
        return serverVersion >= calcVersion(4, 2, 5, 1) && serverVersion < OB_VERSION_4_3_0_0
               || serverVersion >= OB_VERSION_4_3_4_0;
    }

    public boolean isEmptyFamilySupported() {
        return serverVersion >= OB_VERSION_4_2_3_0 && serverVersion < OB_VERSION_4_3_0_0
               || serverVersion > OB_VERSION_4_3_4_0;
    }
}
