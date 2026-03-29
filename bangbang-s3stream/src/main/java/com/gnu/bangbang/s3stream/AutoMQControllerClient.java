package com.gnu.bangbang.s3stream;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.message.CommitStreamSetObjectRequestData;
import org.apache.kafka.common.message.PrepareS3ObjectRequestData;
import org.apache.kafka.common.message.PrepareS3ObjectResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.s3.CommitStreamSetObjectRequest;
import org.apache.kafka.common.requests.s3.PrepareS3ObjectRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

/**
 * AutoMQ Controller에 커스텀 S3 API를 호출하는 클라이언트.
 *
 * AutoMQ는 Kafka 프로토콜을 확장하여 다음 API를 제공:
 *   - PrepareS3Object (505): objectId 할당
 *   - CommitStreamSetObject (506): S3 오브젝트 + 스트림 범위를 KRaft에 등록
 *
 * 이 클라이언트는 Kafka AdminClient를 통해 컨트롤러 노드를 찾고,
 * 저수준 Kafka 프로토콜로 커스텀 요청을 보낸다.
 */
public class AutoMQControllerClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AutoMQControllerClient.class);

    private final Admin admin;
    private final int controllerPort;

    public AutoMQControllerClient(String bootstrapServers) {
        this(bootstrapServers, 9093);
    }

    public AutoMQControllerClient(String bootstrapServers, int controllerPort) {
        this.controllerPort = controllerPort;
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        this.admin = Admin.create(props);
    }

    /**
     * objectId를 미리 할당받는다.
     *
     * @param nodeId    브로커 노드 ID
     * @param count     할당할 object 수
     * @param ttlMs     TTL (밀리초)
     * @return 할당된 첫 번째 objectId
     */
    public long prepareObject(int nodeId, int count, long ttlMs) throws Exception {
        PrepareS3ObjectRequestData data = new PrepareS3ObjectRequestData()
                .setNodeId(nodeId)
                .setPreparedCount(count)
                .setTimeToLiveInMs(ttlMs);

        PrepareS3ObjectRequest request = new PrepareS3ObjectRequest(data, (short) 0);

        byte[] responseBytes = sendToController(ApiKeys.PREPARE_S3_OBJECT, request);

        PrepareS3ObjectResponseData responseData = new PrepareS3ObjectResponseData();
        responseData.read(new org.apache.kafka.common.protocol.ByteBufferAccessor(
                ByteBuffer.wrap(responseBytes)), (short) 0);

        log.debug("PrepareS3Object parsed: errorCode={}, firstS3ObjectId={}",
                responseData.errorCode(), responseData.firstS3ObjectId());

        if (responseData.errorCode() != 0) {
            throw new RuntimeException("PrepareS3Object failed with error code: " + responseData.errorCode());
        }

        long objectId = responseData.firstS3ObjectId();
        log.info("Prepared S3 object: objectId={}", objectId);
        return objectId;
    }

    /**
     * S3에 업로드된 StreamSetObject를 KRaft에 등록한다.
     *
     * @param nodeId        브로커 노드 ID
     * @param nodeEpoch     브로커 에포크
     * @param objectId      prepareObject로 할당받은 ID
     * @param orderId       순서 ID
     * @param objectSize    오브젝트 크기
     * @param streamRanges  이 오브젝트에 포함된 스트림별 범위
     */
    public void commitStreamSetObject(int nodeId, long nodeEpoch, long objectId,
                                       long orderId, long objectSize,
                                       List<StreamRange> streamRanges) throws Exception {
        CommitStreamSetObjectRequestData data = new CommitStreamSetObjectRequestData()
                .setNodeId(nodeId)
                .setNodeEpoch(nodeEpoch)
                .setObjectId(objectId)
                .setOrderId(orderId)
                .setObjectSize(objectSize);

        for (StreamRange sr : streamRanges) {
            data.objectStreamRanges().add(new CommitStreamSetObjectRequestData.ObjectStreamRange()
                    .setStreamId(sr.streamId())
                    .setStreamEpoch(sr.epoch())
                    .setStartOffset(sr.startOffset())
                    .setEndOffset(sr.endOffset()));
        }

        CommitStreamSetObjectRequest request = new CommitStreamSetObjectRequest(data, (short) 0);

        byte[] responseBytes = sendToController(ApiKeys.COMMIT_STREAM_SET_OBJECT, request);

        // response 파싱 — errorCode 확인
        org.apache.kafka.common.message.CommitStreamSetObjectResponseData responseData =
                new org.apache.kafka.common.message.CommitStreamSetObjectResponseData();
        responseData.read(new org.apache.kafka.common.protocol.ByteBufferAccessor(
                ByteBuffer.wrap(responseBytes)), (short) 0);

        log.debug("CommitStreamSetObject: errorCode={}, objectId={}, size={}, streams={}",
                responseData.errorCode(), objectId, objectSize, streamRanges.size());

        if (responseData.errorCode() != 0) {
            throw new RuntimeException("CommitStreamSetObject failed: errorCode=" + responseData.errorCode());
        }
    }

    /**
     * 토픽이 존재하는지 확인하고, 없으면 생성한다.
     */
    public void ensureTopicExists(String topic, int partitions) throws ExecutionException, InterruptedException {
        var topics = admin.listTopics().names().get();
        if (!topics.contains(topic)) {
            admin.createTopics(Collections.singletonList(
                    new NewTopic(topic, partitions, (short) 1))).all().get();
            log.info("Created topic: {}", topic);
        }
    }

    /**
     * 저수준 프로토콜로 컨트롤러에 요청을 보낸다.
     * AutoMQ의 커스텀 API는 컨트롤러에서 처리된다.
     */
    private byte[] sendToController(ApiKeys apiKey, AbstractRequest request) throws Exception {
        // 컨트롤러 노드 찾기
        // 주의: AutoMQ 커스텀 API는 CONTROLLER 리스너에서만 처리됨
        // AdminClient가 반환하는 controller는 EXTERNAL 리스너이므로, CONTROLLER 포트(9093)로 전환
        Node controller = admin.describeCluster().controller().get();
        Node controllerNode = new Node(controller.id(), controller.host(), controllerPort);
        log.debug("Sending {} to controller: {}:{}", apiKey, controllerNode.host(), controllerNode.port());

        // Kafka NetworkClient를 직접 사용하는 대신,
        // AdminClient의 내부 메커니즘을 우회하여 raw 요청/응답을 교환한다.
        // 이를 위해 간단한 소켓 통신으로 Kafka 프로토콜 프레임을 직접 구성한다.

        return sendRawRequest(controllerNode, apiKey, request);
    }

    private byte[] sendRawRequest(Node node, ApiKeys apiKey, AbstractRequest request) throws Exception {
        short apiVersion = 0;
        int correlationId = 1;
        String clientId = "bangbang-importer";

        // Kafka의 RequestHeader + AbstractRequest.serializeWithHeader()로 올바른 프레임 생성
        org.apache.kafka.common.requests.RequestHeader header =
                new org.apache.kafka.common.requests.RequestHeader(apiKey, apiVersion, clientId, correlationId);
        ByteBuffer serialized = request.serializeWithHeader(header);

        // TCP 소켓으로 전송: [size(4)][serialized]
        try (java.net.Socket socket = new java.net.Socket(node.host(), node.port())) {
            socket.setSoTimeout(30000);
            java.io.DataOutputStream out = new java.io.DataOutputStream(socket.getOutputStream());
            out.writeInt(serialized.remaining());
            out.write(serialized.array(), serialized.position(), serialized.remaining());
            out.flush();

            // Response: [size(4)][correlationId(4)][body]
            java.io.DataInputStream in = new java.io.DataInputStream(socket.getInputStream());
            int responseSize = in.readInt();
            if (responseSize < 0 || responseSize > 64 * 1024 * 1024) {
                throw new java.io.IOException("Response size out of bounds: " + responseSize);
            }
            byte[] responseBytes = new byte[responseSize];
            in.readFully(responseBytes);

            // full raw dump for debugging
            StringBuilder fullHex = new StringBuilder();
            for (byte b : responseBytes) fullHex.append(String.format("%02x ", b));
            log.debug("Full response ({} bytes): {}", responseSize, fullHex);

            // Response Header v1: correlationId(4) + tagged_fields(varint=0x00, 1byte)
            int headerSkip = 5;
            byte[] body = new byte[responseSize - headerSkip];
            System.arraycopy(responseBytes, headerSkip, body, 0, body.length);

            return body;
        }
    }

    @Override
    public void close() {
        admin.close();
    }

    public record StreamRange(long streamId, long epoch, long startOffset, long endOffset) {
    }
}
