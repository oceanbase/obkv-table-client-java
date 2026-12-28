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

package com.alipay.oceanbase.rpc.protocol.payload.impl.execute.mutate;

import com.alipay.oceanbase.rpc.ObGlobal;
import com.alipay.oceanbase.rpc.ObVersionInfo;
import com.alipay.oceanbase.rpc.protocol.payload.AbstractPayload;
import com.alipay.oceanbase.rpc.protocol.payload.Pcodes;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.ObTableBatchOperation;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.ObTableQueryAndMutateFlag;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query.ObTableQuery;
import com.alipay.oceanbase.rpc.util.Serialization;
import io.netty.buffer.ByteBuf;

import static com.alipay.oceanbase.rpc.util.Serialization.encodeObUniVersionHeader;
import static com.alipay.oceanbase.rpc.util.Serialization.getObUniVersionHeaderLength;

/**
 *
 OB_SERIALIZE_MEMBER(ObTableQueryAndMutate,
     query_,
     mutations_);
 *
 */
public class ObTableQueryAndMutate extends AbstractPayload {

    private ObTableQuery              tableQuery;
    private ObTableBatchOperation     mutations;
    private boolean                   returnAffectedEntity = false;
    private ObTableQueryAndMutateFlag queryAndMutateFlag   = new ObTableQueryAndMutateFlag();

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
        return encodeWithVersion(ObGlobal.legacyVersion());
    }

    public byte[] encodeWithVersion(ObVersionInfo version) {
        version = ObVersionInfo.orLegacy(version);
        long size = getPayloadContentSize(version);
        int headerLen = (int) getObUniVersionHeaderLength(getVersion(), size);
        byte[] bytes = new byte[headerLen + (int) size];
        int idx = 0;

        // 0. encode header
        // ver + plen + payload
        System.arraycopy(encodeObUniVersionHeader(getVersion(), size), 0, bytes,
            idx, headerLen);
        idx += headerLen;

        // 1. encode payload
        int len = (int) tableQuery.getPayloadSize(version);
        System.arraycopy(tableQuery.encodeWithVersion(version), 0, bytes, idx, len);
        idx += len;

        len = (int) mutations.getPayloadSize();
        System.arraycopy(mutations.encode(), 0, bytes, idx, len);
        idx += len;
        System.arraycopy(Serialization.encodeI8(returnAffectedEntity ? (byte) 1 : (byte) 0), 0,
            bytes, idx, 1);
        idx++;
        long flags = queryAndMutateFlag.getValue();
        len = Serialization.getNeedBytes(flags);
        System.arraycopy(Serialization.encodeVi64(flags), 0, bytes, idx, len);
        idx += len;

        return bytes;
    }

    /*
     * Decode.
     */
    @Override
    public Object decode(ByteBuf buf) {
        return decode(buf, ObGlobal.legacyVersion());
    }

    public Object decode(ByteBuf buf, ObVersionInfo version) {
        version = ObVersionInfo.orLegacy(version);
        super.decode(buf);

        this.tableQuery = new ObTableQuery();
        this.tableQuery.decode(buf, version);

        this.mutations = new ObTableBatchOperation();
        this.mutations.decode(buf);

        this.returnAffectedEntity = Serialization.decodeI8(buf) == 1;
        queryAndMutateFlag.decode(buf);
        return this;
    }

    /*
     * Get payload content size.
     */
    @Override
    public long getPayloadContentSize() {
        return getPayloadContentSize(ObGlobal.legacyVersion());
    }

    public long getPayloadSize(ObVersionInfo version) {
        version = ObVersionInfo.orLegacy(version);
        long size = getPayloadContentSize(version);
        return getObUniVersionHeaderLength(getVersion(), size) + size;
    }

    private long getPayloadContentSize(ObVersionInfo version) {
        return tableQuery.getPayloadSize(version) //
               + mutations.getPayloadSize() //
               + Serialization.getNeedBytes(queryAndMutateFlag.getValue()) + 1;// returnAffectedEntity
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
     * Get mutations.
     */
    public ObTableBatchOperation getMutations() {
        return mutations;
    }

    /*
     * Set mutations.
     */
    public void setMutations(ObTableBatchOperation mutations) {
        this.mutations = mutations;
    }

    /*
     * Is returning affected entity.
     */
    public boolean isReturnAffectedEntity() {
        return returnAffectedEntity;
    }

    /*
     * Set returning affected entity.
     */
    public void setReturnAffectedEntity(boolean returnAffectedEntity) {
        this.returnAffectedEntity = returnAffectedEntity;
    }

    public boolean isReadonly() {
        return false;
    }

    public void setIsCheckAndExecute(boolean isCheckAndExecute) {
        queryAndMutateFlag.setIsCheckAndExecute(isCheckAndExecute);
    }

    public void setIsCheckNoExists(boolean isCheckNoExists) {
        queryAndMutateFlag.setIsCheckNotExists(isCheckNoExists);
    }

    public void setIsUserSpecifiedT(boolean isUserSpecifiedT) {
        queryAndMutateFlag.setIsUserSpecifiedT(isUserSpecifiedT);
    }

    public void setIsRollbackWhenCheckFailed(boolean isRollbackWhenCheckFailed) {
        queryAndMutateFlag.setIsRollbackWhenCheckFailed(isRollbackWhenCheckFailed);
    }
}
