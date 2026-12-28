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

package com.alipay.oceanbase.rpc.protocol.payload.impl.execute;

import com.alipay.oceanbase.rpc.ObVersionInfo;
import com.alipay.oceanbase.rpc.protocol.payload.AbstractPayload;
import com.alipay.oceanbase.rpc.protocol.payload.Constants;
import com.alipay.oceanbase.rpc.protocol.payload.Credentialable;
import com.alipay.oceanbase.rpc.util.ObBytesString;
import com.alipay.oceanbase.rpc.util.Serialization;
import io.netty.buffer.ByteBuf;

public abstract class ObTableAbstractOperationRequest extends AbstractPayload implements
                                                                             Credentialable {

    protected ObBytesString           credential;                                              // the credential returned when login. 登陆时返回的证书
    protected String                  tableName;                                               // table name. 待访问的表名
    protected long                    tableId                 = Constants.OB_INVALID_ID;       // table id. 如果知道表id，可以用于优化，如果不知道，设定为OB_INVALID_ID
    protected long                    partitionId             = Constants.INVALID_TABLET_ID;   // Constants.OB_INVALID_ID; // partition id / tabletId. 如果知道表分区id，可以用于优化，如果不知道，设定为OB_INVALID_ID
    protected ObTableEntityType       entityType              = ObTableEntityType.KV;          // entity type. 如果明确entity类型，可以用于优化，如果不知道，设定为ObTableEntityType::DYNAMIC
    protected ObReadConsistency       consistencyLevel        = ObReadConsistency.STRONG;      // read consistency level. 读一致性
    // Retain the protected enum for subclasses. Combined flags belong to this request.
    private int                       optionFlags             = -1;
    protected ObTableOptionFlag       option_flag             = ObTableOptionFlag.DEFAULT;
    protected boolean                 returningAffectedEntity = false;
    protected boolean                 returningAffectedRows   = false;
    protected OHOperationType         hbaseOpType             = OHOperationType.INVALID; // for table operations, this will be INVALID(0)

    /*
     * Get payload content size.
     */
    @Override
    public long getPayloadContentSize() {
        return Serialization.getNeedBytes(credential) + Serialization.getNeedBytes(tableName)
               + Serialization.getNeedBytes(tableId) + partitionIdSize() + 2 + 3;
    }

    // Only standalone callers of the original API can omit the target version.
    private ObVersionInfo wireVersion;

    public void setWireVersion(ObVersionInfo version) {
        wireVersion = version;
        resetPayloadContentSize();
    }

    protected void bindNestedRequest(ObTableAbstractOperationRequest request) {
        if (request != null) {
            request.setWireVersion(wireVersion);
        }
    }

    protected ObVersionInfo wireVersion() {
        return ObVersionInfo.orLegacy(wireVersion);
    }

    protected int partitionIdSize() {
        return wireVersion().isV4OrLater() ? 8 : Serialization.getNeedBytes(partitionId);
    }

    protected int encodePartitionId(byte[] bytes, int idx) {
        byte[] id = wireVersion().isV4OrLater() ? Serialization.encodeI64(partitionId)
                : Serialization.encodeVi64(partitionId);
        System.arraycopy(id, 0, bytes, idx, id.length);
        return idx + id.length;
    }

    protected long decodePartitionId(ByteBuf buf) {
        return wireVersion().isV4OrLater() ? Serialization.decodeI64(buf) : Serialization.decodeVi64(buf);
    }

    protected void decodeQueryOptions(ByteBuf buf) {
        setOptionFlags(buf.readUnsignedByte());
        hbaseOpType = OHOperationType.valueOf(buf.readByte());
    }

    protected int encodeCredential(byte[] bytes, int idx) {
        byte[] strbytes = Serialization.encodeBytesString(credential);
        System.arraycopy(strbytes, 0, bytes, idx, strbytes.length);
        idx += strbytes.length;
        return idx;
    }

    /*
     * tabletId also be treated as patitionId.
     */
    protected int encodeTableMetaWithPartitionId(byte[] bytes, int idx) {
        byte[] strbytes = Serialization.encodeVString(tableName);
        System.arraycopy(strbytes, 0, bytes, idx, strbytes.length);
        idx += strbytes.length;
        int len = Serialization.getNeedBytes(tableId);
        System.arraycopy(Serialization.encodeVi64(tableId), 0, bytes, idx, len);
        idx += len;
        idx = encodePartitionId(bytes, idx);
        System.arraycopy(Serialization.encodeI8(entityType.getByteValue()), 0, bytes, idx, 1);
        idx += 1;
        return idx;
    }

    protected int encodeTableMetaWithoutPartitionId(byte[] bytes, int idx) {
        byte[] strbytes = Serialization.encodeVString(tableName);
        System.arraycopy(strbytes, 0, bytes, idx, strbytes.length);
        idx += strbytes.length;
        int len = Serialization.getNeedBytes(tableId);
        System.arraycopy(Serialization.encodeVi64(tableId), 0, bytes, idx, len);
        idx += len;
        System.arraycopy(Serialization.encodeI8(entityType.getByteValue()), 0, bytes, idx, 1);
        idx += 1;
        return idx;
    }

    protected int encodeConsistencyLevel(byte[] bytes, int idx) {
        System.arraycopy(Serialization.encodeI8(consistencyLevel.getByteValue()), 0, bytes, idx, 1);
        idx++;
        return idx;
    }

    /*
     * Get credential.
     */
    public ObBytesString getCredential() {
        return credential;
    }

    /*
     * Set timeout.
     */
    public void setTimeout(long timeout) {
        this.timeout = timeout;
    }

    /*
     * Set tenant id.
     */
    public void setTenantId(long tenantId) {
        this.tenantId = tenantId;
    }

    /*
     * Set credential.
     */
    @Override
    public void setCredential(ObBytesString credential) {
        this.credential = credential;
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
     * Get table id.
     */
    public long getTableId() {
        return tableId;
    }

    /*
     * Set table id.
     */
    public void setTableId(long tableId) {
        this.tableId = tableId;
    }

    /*
     * Get partition id.
     */
    public long getPartitionId() {
        return partitionId;
    }

    /*
     * Set partition id.
     */
    public void setPartitionId(long partitionId) {
        this.partitionId = partitionId;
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

    /*
     * Get consistency level.
     */
    public ObReadConsistency getConsistencyLevel() {
        return consistencyLevel;
    }

    /*
     * Set consistency level.
     */
    public void setConsistencyLevel(ObReadConsistency consistencyLevel) {
        this.consistencyLevel = consistencyLevel;
    }

    /*
     * Set option flag.
     */
    public void setOptionFlag(ObTableOptionFlag flag) {
        option_flag = flag;
        // Snapshot explicitly supplied legacy options before the shared enum changes.
        setOptionFlags(flag.getValue());
    }

    public int getOptionFlags() {
        return hasOptionFlags() ? optionFlags : option_flag.mask();
    }

    public void setOptionFlags(int flags) {
        updateOptionFlags(0xff, flags);
    }

    protected boolean hasOptionFlags() {
        return optionFlags >= 0;
    }

    protected void updateOptionFlags(int mask, int flags) {
        optionFlags = (getOptionFlags() & ~mask) | (flags & mask);
    }

    protected void setOption(ObTableOptionFlag option, boolean enabled) {
        int mask = option.mask();
        updateOptionFlags(mask, enabled ? mask : 0);
    }

    public void setServerCanRetry(boolean canRetry) {
        setOption(ObTableOptionFlag.SERVER_CAN_RETRY, canRetry);
    }

    public boolean getServerCanRetry() {
        return (getOptionFlags() & ObTableOptionFlag.SERVER_CAN_RETRY.mask()) != 0;
    }

    public void setNeedTabletId(boolean needTabletId) {
        setOption(ObTableOptionFlag.DIS_NEED_TABLET_ID, needTabletId);
    }

    public void setHbaseOpType(OHOperationType hbaseOpType) {
        this.hbaseOpType = hbaseOpType;
    }

    public OHOperationType getHbaseOpType() {
        return hbaseOpType;
    }

    public boolean getNeedTabletId() {
        return (getOptionFlags() & ObTableOptionFlag.DIS_NEED_TABLET_ID.mask()) != 0;
    }

    /*
     * Is returning affected entity.
     */
    public boolean isReturningAffectedEntity() {
        return returningAffectedEntity;
    }

    /*
     * Set returning affected entity.
     */
    public void setReturningAffectedEntity(boolean returningAffectedEntity) {
        this.returningAffectedEntity = returningAffectedEntity;
    }

    /*
     * Is returning affected rows.
     */
    public boolean isReturningAffectedRows() {
        return returningAffectedRows;
    }

    /*
     * Set returning affected rows.
     */
    public void setReturningAffectedRows(boolean returningAffectedRows) {
        this.returningAffectedRows = returningAffectedRows;
    }
}
