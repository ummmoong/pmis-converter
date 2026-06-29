package com.kdn.pmisconverter;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.jdbc.DataSourceBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.Map.Entry;
import java.util.Properties;

@Configuration
public class ApplicationConfig {
    private static final Logger logger = LoggerFactory.getLogger(ApplicationConfig.class);
    private Properties consumerConfig = new Properties();
    private Properties producerConfig = new Properties();
    private DataSourceBuilder dataSourceBuilder = DataSourceBuilder.create();
    private List<String> plantCodes;
    private List<String> orgTopics;
    private String stdTopic;
    private String errTopic;
    private String noMasterTopic;
    private int threadCnt;
    private String timeColumn;
    private List<String> excludeKeys;

    public ApplicationConfig() throws IOException, ConfigException {
        build();
    }

    private void build() throws ConfigException {
        File configFile = new File("config" + File.separator + "application.properties");
        if (!configFile.exists()) {
            File f = new File(getParentDirectoryFromJar());
            configFile = new File(f.toString() + File.separator + "config" + File.separator + "application.properties");
        }
        Properties prop = new Properties();
        try {
            prop.load(new FileInputStream(configFile));
        } catch (Exception e) {
            throw new ConfigException("Error processing " + configFile.getPath(), e);
        }

        for (Entry<Object, Object> entry : prop.entrySet()) {
            String key = entry.getKey().toString().trim();
            String value = entry.getValue().toString().trim();
            switch (key) {
                case "bootstrap.servers":
                    consumerConfig.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, value);
                    producerConfig.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, value);
                    break;
                case "linger.ms":
                    producerConfig.setProperty(ProducerConfig.LINGER_MS_CONFIG, value); break;
                case "batch.size":
                    producerConfig.setProperty(ProducerConfig.BATCH_SIZE_CONFIG, value); break;
                case "compression.type":
                    producerConfig.setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, value); break;
                case "buffer.memory":
                    producerConfig.setProperty(ProducerConfig.BUFFER_MEMORY_CONFIG, value); break;
                case "acks":
                    producerConfig.setProperty(ProducerConfig.ACKS_CONFIG, value); break;
                case "auto.offset.reset":
                    consumerConfig.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, value); break;
                case "fetch.min.bytes":
                    consumerConfig.setProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, value); break;
                case "fetch.max.wait.ms":
                    consumerConfig.setProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, value); break;
                case "group.id":
                    consumerConfig.setProperty(ConsumerConfig.GROUP_ID_CONFIG, value); break;
                case "key.deserializer":
                    consumerConfig.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, value); break;
                case "value.deserializer":
                    consumerConfig.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, value); break;
                case "max.poll.records":
                    consumerConfig.setProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, value); break;
                case "key.serializer":
                    producerConfig.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, value); break;
                case "value.serializer":
                    producerConfig.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, value); break;
                case "spring.datasource.driver-class-name":
                    dataSourceBuilder.driverClassName(value); break;
                case "spring.datasource.url":
                    dataSourceBuilder.url(value); break;
                case "spring.datasource.username":
                    dataSourceBuilder.username(value); break;
                case "spring.datasource.password":
                    dataSourceBuilder.password(value); break;
                case "converter.threadCnt":
                    threadCnt = Integer.parseInt(value); break;
                case "converter.org.topic":
                    orgTopics = Arrays.asList(value.split(",")); break;
                case "converter.std.topic":
                    stdTopic = value; break;
                case "converter.error.topic":
                    errTopic = value; break;
                case "converter.nomaster.topic":
                    noMasterTopic = value; break;
                case "converter.plantcodes":
                    plantCodes = Arrays.asList(value.split(",")); break;
                case "converter.time.column":
                    timeColumn = value; break;
                case "converter.exclude.keys":
                    excludeKeys = Arrays.asList(value.split(",")); break;
            }
        }
        consumerConfig.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    }

    @Bean
    public DataSource dataSource() { return dataSourceBuilder.build(); }

    public Properties getConsumerConfig() { return consumerConfig; }
    public Properties getProducerConfig() { return producerConfig; }
    public List<String> getPlantCodes() { return plantCodes; }
    public List<String> getOrgTopics() { return orgTopics; }
    public String getStdTopic() { return stdTopic; }
    public String getErrTopic() { return errTopic; }
    public String getNoMasterTopic() { return noMasterTopic; }
    public int getThreadCnt() { return threadCnt; }
    public String getTimeColumn() { return timeColumn; }
    public List<String> getExcludeKeys() { return excludeKeys; }

    public String getParentDirectoryFromJar() {
        String dirtyPath = ApplicationConfig.class.getResource("").toString();
        String jarPath = dirtyPath.replaceAll("^.*file:/", "");
        jarPath = jarPath.replaceAll("jar!.*", "jar");
        jarPath = jarPath.replaceAll("%20", " ");
        if (!jarPath.endsWith(".jar")) {
            jarPath = jarPath.replaceAll("/classes/.*", "/classes/");
        }
        return Paths.get(jarPath).getParent().toString();
    }

    public static class ConfigException extends Exception {
        public ConfigException(String msg, Exception e) { super(msg, e); }
    }
}
