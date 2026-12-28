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

import com.alipay.oceanbase.rpc.ObGlobal;
import com.alipay.oceanbase.rpc.ObVersionInfo;
import com.alipay.oceanbase.rpc.bolt.protocol.ObTablePacket;
import com.alipay.oceanbase.rpc.exception.ObTableUnexpectedException;
import com.alipay.oceanbase.rpc.table.ObTable;
import com.alipay.oceanbase.rpc.protocol.packet.ObRpcPacketHeader;
import com.alipay.oceanbase.rpc.protocol.payload.AbstractPayload;
import com.alipay.oceanbase.rpc.protocol.payload.Pcodes;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.Assert;
import org.junit.Test;

public class ObTableRemotingChecksumTest {

    @Test(expected = ObTableUnexpectedException.class)
    public void unknownTargetCannotSendBusinessRequests() throws Exception {
        ObTableConnection connection = new ObTableConnection(new ObTable(), false);
        new ObTableRemoting(new ObPacketFactory(false)).invokeSync(connection,
            new FixedPayload(new byte[0]), 100);
    }

    @Test(expected = ObTableUnexpectedException.class)
    public void nullTargetCannotSendBusinessRequests() throws Exception {
        ObTable table = new ObTable() {
            @Override
            public ObVersionInfo getVersionInfo() {
                return null;
            }
        };
        new ObTableRemoting(new ObPacketFactory(false)).invokeSync(
            new ObTableConnection(table, false), new FixedPayload(new byte[0]), 100);
    }

    @Test
    public void singleArgumentOverrideSeesEveryTargetOnTheSameFactory() {
        // Stop after encoding so the test exercises invokeSync without sending a packet.
        class RecordingFactory extends ObPacketFactory {
            final RuntimeException encoded = new RuntimeException();
            int calls;
            int headerLength;

            RecordingFactory() {
                super(false);
            }

            @Override
            public ObTablePacket createRequestCommand(Object request) {
                calls++;
                headerLength = super.createRequestCommand(request).getPacketContent()[4] & 0xff;
                throw encoded;
            }
        }
        RecordingFactory factory = new RecordingFactory();
        ObTableRemoting remoting = new ObTableRemoting(factory);
        ObTableConnection modern = connectionFor(ObGlobal.OB_VERSION_4_2_5_2);
        ObTableConnection legacy = connectionFor(ObGlobal.calcVersion(2, 2, 77, 0));
        FixedPayload payload = new FixedPayload(new byte[] { 5, 6, 7, 8 }) {
            @Override
            public int getPcode() {
                return Pcodes.OB_TABLE_API_EXECUTE;
            }
        };
        for (ObTableConnection target : new ObTableConnection[] { modern, legacy, modern }) {
            Assert.assertSame(factory.encoded, Assert.assertThrows(RuntimeException.class,
                () -> remoting.invokeSync(target, payload, 100)));
            Assert.assertEquals(target == modern ? 184 : 128, factory.headerLength);
        }
        Assert.assertEquals(3, factory.calls);
    }

    private static ObTableConnection connectionFor(long serverVersion) {
        ObTable table = new ObTable();
        table.getServerCapacity().recordLogin(new ObVersionInfo(serverVersion, 0), 0);
        return new ObTableConnection(table, false) {
            @Override
            public long getNextSequence() {
                return 1;
            }
        };
    }

    @Test
    public void testRequestChecksumRemainsEnabled() {
        byte[] payloadContent = new byte[] { 5, 6, 7, 8 };
        FixedPayload payload = new FixedPayload(payloadContent);
        ObTablePacket packet = new ObPacketFactory(false).createRequestCommand(payload);
        ByteBuf packetContent = Unpooled.wrappedBuffer(packet.getPacketContent());
        try {
            ObRpcPacketHeader header = new ObRpcPacketHeader();
            header.decode(packetContent);

            Assert.assertEquals(0x8762fcd6L, header.getChecksum());
        } finally {
            packetContent.release();
        }
    }

    private static class FixedPayload extends AbstractPayload {
        private final byte[] content;

        FixedPayload(byte[] content) {
            this.content = content;
        }

        @Override
        public int getPcode() {
            return Pcodes.OB_TABLE_API_LOGIN;
        }

        @Override
        public byte[] encode() {
            return content;
        }

        @Override
        public long getPayloadContentSize() {
            return content.length;
        }
    }
}
