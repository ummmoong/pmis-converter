package com.kdn.pmisconverter.controll;

import com.kdn.pmisconverter.ApplicationConfig;
import com.kdn.pmisconverter.mapper.Tag;
import com.kdn.pmisconverter.support.RecordConvert;
import com.kdn.pmisconverter.support.RecordSeparate;
import com.kdn.pmisconverter.support.RecordType;
import com.kdn.pmisconverter.support.RecordVerify;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.json.simple.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class RunnableConverterModule implements Runnable {
    private static final Logger logger = LoggerFactory.getLogger(RunnableConverterModule.class);

    private final ApplicationConfig config;
    private final RecordVerify recordVerify;
    private final RecordConvert recordConvert;
    private final RecordSeparate recordSeparate;
    private final HashMap<String, Tag> tagMap;

    private static final AtomicInteger processCnt = new AtomicInteger(0);
    private static final AtomicInteger errorCnt = new AtomicInteger(0);
    private static final AtomicBoolean isRunning = new AtomicBoolean(true);
    private static final Set<String> threadInfo = new HashSet<>();

    public RunnableConverterModule(HashMap<String, Tag> tagMap, ApplicationConfig config,
                                   RecordVerify recordVerify, RecordConvert recordConvert,
                                   RecordSeparate recordSeparate) {
        this.tagMap = tagMap;
        this.config = config;
        this.recordVerify = recordVerify;
        this.recordConvert = recordConvert;
        this.recordSeparate = recordSeparate;
    }

    @Override
    public void run() {
        String stdTopic = config.getStdTopic();
        String errTopic = config.getErrTopic();
        String noMasterTopic = config.getNoMasterTopic();
        String timeColumn = config.getTimeColumn();
        List<String> excludeKeys = config.getExcludeKeys();

        KafkaProducer<String, String> producer = new KafkaProducer<>(config.getProducerConfig());
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config.getConsumerConfig());

        // 여러 org 토픽 구독
        consumer.subscribe(config.getOrgTopics());

        int processTempCnt = 0;
        int errorTempCnt = 0;
        Map<TopicPartition, OffsetAndMetadata> currentOffsets = new HashMap<>();

        threadInfo.add(Thread.currentThread().getName());
        logger.info("{} Task start - subscribing to: {}", Thread.currentThread().getName(), config.getOrgTopics());

        try {
            while (isRunning.get()) {
                ConsumerRecords<String, String> records = consumer.poll(30000);
                for (ConsumerRecord<String, String> record : records) {
                    // flat JSON → 태그별 분리
                    List<JSONObject> tags = recordSeparate.doSeparate(record.value(), timeColumn, excludeKeys);

                    for (JSONObject tagJson : tags) {
                        String orgTag = (String) tagJson.get("org_tag");
                        tagJson.remove("org_tag");

                        switch (recordVerify.isValid(orgTag, tagJson, tagMap)) {
                            case VALID:
                                Tag tag = tagMap.get(orgTag);
                                String stdMsg = recordConvert.doConvert(orgTag, tagJson, tag);
                                producer.send(new ProducerRecord<>(stdTopic, orgTag, stdMsg));
                                processTempCnt++;
                                break;
                            case NOMASTER:
                                String noMasterMsg = recordConvert.doConvertNoMaster(orgTag, tagJson);
                                producer.send(new ProducerRecord<>(noMasterTopic, orgTag, noMasterMsg));
                                processTempCnt++;
                                break;
                            case ERROR:
                                producer.send(new ProducerRecord<>(errTopic, orgTag, tagJson.toJSONString()));
                                errorTempCnt++;
                                break;
                        }
                    }

                    currentOffsets.put(
                            new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1, null)
                    );
                }
                processCnt.addAndGet(processTempCnt);
                errorCnt.addAndGet(errorTempCnt);
                processTempCnt = errorTempCnt = 0;
                if (!records.isEmpty()) {
                    consumer.commitAsync(currentOffsets, null);
                }
            }
        } catch (Exception e) {
            logger.error("Error in converter module: {}", Arrays.toString(e.getStackTrace()));
        } finally {
            producer.flush();
            producer.close();
            consumer.commitSync(currentOffsets);
            consumer.close();
            logger.info("{} Task Complete", Thread.currentThread().getName());
            threadInfo.remove(Thread.currentThread().getName());
        }
    }

    public static void shutdown() { isRunning.set(false); }
    public static Boolean getThreadInfo() { return threadInfo.isEmpty(); }
    public static int getProcessCnt() { return processCnt.get(); }
    public static int getErrorCnt() { return errorCnt.get(); }
    public static void cntInit() { errorCnt.set(0); processCnt.set(0); }
}
