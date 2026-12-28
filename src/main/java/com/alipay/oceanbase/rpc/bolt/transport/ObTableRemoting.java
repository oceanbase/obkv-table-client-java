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

package com.alipay.oceanbase.rpc.bolt.transport;

import com.alipay.oceanbase.rpc.ObVersionInfo;
import com.alipay.oceanbase.rpc.bolt.protocol.ObTablePacket;
import com.alipay.oceanbase.rpc.bolt.protocol.ObTablePacketCode;
import com.alipay.oceanbase.rpc.exception.*;
import com.alipay.oceanbase.rpc.protocol.packet.ObCompressType;
import com.alipay.oceanbase.rpc.protocol.payload.*;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.OHOperationType;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.ObFetchPartitionMetaResult;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.ObTableAbstractOperationRequest;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.ObTableApiMove;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.ObTableEntityType;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.ObTableLSOpRequest;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.ObTableLSOpResult;
import com.alipay.oceanbase.rpc.protocol.payload.impl.login.ObTableLoginRequest;
import com.alipay.oceanbase.rpc.util.TableClientLoggerFactory;
import com.alipay.oceanbase.rpc.util.TraceUtil;
import com.alipay.remoting.*;
import com.alipay.remoting.exception.RemotingException;
import io.netty.buffer.ByteBuf;
import org.slf4j.Logger;

import static com.alipay.oceanbase.rpc.protocol.packet.ObCompressType.INVALID_COMPRESSOR;
import static com.alipay.oceanbase.rpc.protocol.packet.ObCompressType.NONE_COMPRESSOR;

public class ObTableRemoting extends BaseRemoting {

    private static final Logger logger = TableClientLoggerFactory.getLogger(ObTableRemoting.class);

    /*
     * Ob table remoting.
     */
    public ObTableRemoting(CommandFactory commandFactory) {
        super(commandFactory);
    }

    /*
     * Invoke sync.
     */
    public ObPayload invokeSync(final ObTableConnection conn, final ObPayload request,
                                final int timeoutMillis) throws RemotingException,
                                                        InterruptedException {

        // Keep one target snapshot for both directions of this RPC, including redirects.
        ObVersionInfo version = ObVersionInfo.orUnknown(conn.getObTable().getVersionInfo());
        boolean loginRequest = request instanceof ObTableLoginRequest;
        if (!loginRequest && version.getServerVersion() == 0) {
            throw new ObTableUnexpectedException("Missing target version for business RPC");
        }
        if (request instanceof ObTableAbstractOperationRequest) {
            ((ObTableAbstractOperationRequest) request).setWireVersion(version);
        } else if (request instanceof ObTableLSOpRequest) {
            ((ObTableLSOpRequest) request).setWireVersion(version);
        }

        request.setSequence(conn.getNextSequence());
        request.setUniqueId(conn.getUniqueId());

        if (request instanceof Credentialable) {
            if (conn.getCredential() == null) {
                String errMessage = TraceUtil.formatTraceMessage(conn, request,
                    "credential is null");
                logger.warn(errMessage);
                throw new ObTableUnexpectedException(errMessage);
            }
            ((Credentialable) request).setCredential(conn.getCredential());
        }
        if (request instanceof AbstractPayload) {
            AbstractPayload payload = (AbstractPayload) request;
            // Login uses the system tenant. Rebind the header on every attempt, including redirects.
            payload.setTenantId(loginRequest ? 1 : conn.getTenantId());
            payload.setLegacyHeader(version.getServerVersion() != 0 && !version.isV4OrLater());
        }

        ObTablePacket obRequest = getCommandFactory().createRequestCommand(request);

        ObTablePacket response = (ObTablePacket) super.invokeSync(conn.getConnection(), obRequest,
            timeoutMillis);

        if (response == null) {
            String errMessage = TraceUtil.formatTraceMessage(conn, request, "get null response");
            ExceptionUtil.throwObTableTransportException(errMessage,
                TransportCodes.BOLT_RESPONSE_NULL);
            return null;
        } else if (!response.isSuccess()) {
            String errMessage = TraceUtil.formatTraceMessage(conn, request,
                "get an error response: " + response.getMessage() + ", transportCode: " + response.getTransportCode());
            response.releaseByteBuf();
            ExceptionUtil.throwObTableTransportException(errMessage, response.getTransportCode());
            return null;
        }

        try {
            // decode packet header first
            response.decodePacketHeader();
            ObCompressType compressType = response.getHeader().getObCompressType();
            if (compressType != INVALID_COMPRESSOR && compressType != NONE_COMPRESSOR) {
                String errMessage = TraceUtil.formatTraceMessage(
                    conn,
                    request,
                    "Rpc Result is compressed. Java Client is not supported. msg:"
                            + response.getMessage());
                throw new FeatureNotSupportedException(errMessage);
            }
            ByteBuf buf = response.getPacketContentBuf();

            // decode ResultCode for response packet
            boolean isRoutingWrong = false;
            boolean isNeedRefreshMeta = false;
            ObRpcResultCode resultCode = new ObRpcResultCode();
            resultCode.decode(buf);
            logger.debug("require_rerouting: {}, need_refresh_kv_meta: {}"
                    , response.getHeader().isRoutingWrong(), response.getHeader().isNeedRefreshKvMeta());
            if (response.getHeader().getPcode() != Pcodes.OB_TABLE_API_MOVE) {
                if (resultCode.getRcode() != 0) {
                    String errMessage = TraceUtil.formatTraceMessage(conn, request,
                            "meet exception: [error code:" + resultCode.getRcode() + "]"
                                    + resultCode.getErrMsg());
                    logger.debug(errMessage);
                    if (needFetchMeta(resultCode.getRcode())) {
                        throw new ObTableNeedFetchMetaException(errMessage, resultCode.getRcode());
                    } else if (needFetchPartitionLocation(resultCode.getRcode())) {
                        throw new ObTableRoutingWrongException(errMessage, resultCode.getRcode());
                    } else {
                        logger.warn(errMessage);
                        ExceptionUtil.throwObTableException(conn.getObTable().getIp(), conn
                                .getObTable().getPort(), response.getHeader().getTraceId1(), response
                                .getHeader().getTraceId0(), resultCode.getRcode(), resultCode.getErrMsg());
                    }
                } else if (resultCode.getRcode() == 0 && response.getHeader().isRoutingWrong()) {
                    // if distributed capability is supported and enabled
                    // just need to refresh table entry, no need to retry
                    String errMessage = TraceUtil.formatTraceMessage(conn, request,
                            "meet exception and retry successfully in server: [require_rerouting :" + response.getHeader().isRoutingWrong()
                                    + ", need_refresh_kv_meta :" + response.getHeader().isNeedRefreshKvMeta() + "]");
                    logger.debug(errMessage);
                    isRoutingWrong = true;
                    if (response.getHeader().isNeedRefreshKvMeta()) {
                        isNeedRefreshMeta = true;
                    }
                }
            }

            // decode payload itself
            ObPayload payload;
            if (response.getCmdCode() instanceof ObTablePacketCode) {
                payload = ((ObTablePacketCode) response.getCmdCode()).newPayload(response
                    .getHeader());
                payload.setSequence(response.getHeader().getTraceId1());
                payload.setUniqueId(response.getHeader().getTraceId0());
                payload.setIsRoutingWrong(isRoutingWrong);
                payload.setIsNeedRefreshMeta(isNeedRefreshMeta);
            } else {
                String errMessage = TraceUtil.formatTraceMessage(conn, response,
                    "receive unexpected command code: " + response.getCmdCode().value());
                throw new ObTableUnexpectedException(errMessage, resultCode.getRcode());
            }
            if (payload instanceof ObTableLSOpResult && request instanceof ObTableLSOpRequest) {
                ObTableLSOpRequest lsRequest = (ObTableLSOpRequest) request;
                OHOperationType hbaseOpType = lsRequest.getHbaseOpType();
                boolean eligibleHBaseBatchGet = lsRequest.getEntityType() == ObTableEntityType.HKV
                    && (hbaseOpType == OHOperationType.GET_LIST
                        || hbaseOpType == OHOperationType.BATCH);
                ((ObTableLSOpResult) payload).setDecodeHBaseKqtv(eligibleHBaseBatchGet);
            }
            try {
                if (payload instanceof ObFetchPartitionMetaResult) {
                    ((ObFetchPartitionMetaResult) payload).decode(buf, version);
                } else if (payload instanceof ObTableApiMove) {
                    ((ObTableApiMove) payload).decode(buf, version);
                } else {
                    payload.decode(buf);
                }
            } catch (Exception e) {
                String errMessage = TraceUtil.formatTraceMessage(conn, response,
                        "payload decode meet exception");
                throw new RuntimeException(errMessage, e);
            }
            return payload;
        } finally {
            // Very important to release ByteBuf memory
            response.releaseByteBuf();
        }
    }

    @Override
    protected InvokeFuture createInvokeFuture(RemotingCommand request, InvokeContext invokeContext) {
        return new ObClientFuture(request.getId());
    }

    @Override
    protected InvokeFuture createInvokeFuture(Connection conn, RemotingCommand request,
                                              InvokeContext invokeContext,
                                              InvokeCallback invokeCallback) {
        return new ObClientFuture(request.getId());
    }

    // schema changed
    private boolean needFetchMeta(int errorCode) {
        return errorCode == ResultCodes.OB_SCHEMA_ERROR.errorCode
               || errorCode == ResultCodes.OB_TABLE_NOT_EXIST.errorCode
               || errorCode == ResultCodes.OB_TABLET_NOT_EXIST.errorCode
               || errorCode == ResultCodes.OB_LS_NOT_EXIST.errorCode
               || errorCode == ResultCodes.OB_MAPPING_BETWEEN_TABLET_AND_LS_NOT_EXIST.errorCode
               || errorCode == ResultCodes.OB_SNAPSHOT_DISCARDED.errorCode
               || errorCode == ResultCodes.OB_SCHEMA_EAGAIN.errorCode
               || errorCode == ResultCodes.OB_ERR_WAIT_REMOTE_SCHEMA_REFRESH.errorCode
               || errorCode == ResultCodes.OB_GTS_NOT_READY.errorCode
               || errorCode == ResultCodes.OB_ERR_OPERATION_ON_RECYCLE_OBJECT.errorCode;
    }

    private boolean needFetchPartitionLocation(int errorCode) {
        return errorCode == ResultCodes.OB_LOCATION_LEADER_NOT_EXIST.errorCode
               || errorCode == ResultCodes.OB_NOT_MASTER.errorCode
               || errorCode == ResultCodes.OB_RS_NOT_MASTER.errorCode
               || errorCode == ResultCodes.OB_RS_SHUTDOWN.errorCode
               || errorCode == ResultCodes.OB_RPC_SEND_ERROR.errorCode
               || errorCode == ResultCodes.OB_RPC_POST_ERROR.errorCode
               || errorCode == ResultCodes.OB_PARTITION_NOT_EXIST.errorCode
               || errorCode == ResultCodes.OB_LOCATION_NOT_EXIST.errorCode
               || errorCode == ResultCodes.OB_PARTITION_IS_STOPPED.errorCode
               || errorCode == ResultCodes.OB_PARTITION_IS_BLOCKED.errorCode
               || errorCode == ResultCodes.OB_SERVER_IS_INIT.errorCode
               || errorCode == ResultCodes.OB_SERVER_IS_STOPPING.errorCode
               || errorCode == ResultCodes.OB_TRANS_RPC_TIMEOUT.errorCode
               || errorCode == ResultCodes.OB_NO_READABLE_REPLICA.errorCode;
    }
}
