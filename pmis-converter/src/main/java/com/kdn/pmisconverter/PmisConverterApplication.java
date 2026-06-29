package com.kdn.pmisconverter;

import com.kdn.pmisconverter.controll.RunnableConverterModule;
import com.kdn.pmisconverter.mapper.Tag;
import com.kdn.pmisconverter.service.ConverterDataService;
import com.kdn.pmisconverter.support.RecordConvert;
import com.kdn.pmisconverter.support.RecordSeparate;
import com.kdn.pmisconverter.support.RecordVerify;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;

import java.util.HashMap;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@SpringBootApplication
public class PmisConverterApplication {
    private static final Logger logger = LoggerFactory.getLogger(PmisConverterApplication.class);

    public static void main(String[] args) {
        try (ConfigurableApplicationContext ctx = SpringApplication.run(PmisConverterApplication.class, args)) {
            ApplicationConfig cf = ctx.getBean(ApplicationConfig.class);
            RecordVerify rv = ctx.getBean(RecordVerify.class);
            RecordConvert rc = ctx.getBean(RecordConvert.class);
            RecordSeparate rs = ctx.getBean(RecordSeparate.class);
            ConverterDataService cds = ctx.getBean(ConverterDataService.class);

            // 태그 마스터 로드 (TAG_NM + MENO_CD 기준 - MENO_CD별로 구분 필요시 key를 TAG_NM_MENO_CD로)
            List<Tag> tagList = cds.selectAllTags(cf.getPlantCodes());
            HashMap<String, Tag> tagMap = new HashMap<>();
            for (Tag tag : tagList) {
                tagMap.put(tag.getOrgTag(), tag);
            }
            tagList.clear();
            logger.info("Loaded {} tags from master DB", tagMap.size());

            // 스레드 풀 생성
            int mxTh = cf.getThreadCnt();
            ExecutorService ex = Executors.newFixedThreadPool(mxTh, runnable -> new Thread(runnable));
            for (int i = 0; i < mxTh; i++) {
                ex.execute(new RunnableConverterModule(tagMap, cf, rv, rc, rs));
            }

            // 모니터링
            ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
            scheduler.scheduleAtFixedRate(() -> {
                logger.info("Processing: {}, Error: {}",
                        RunnableConverterModule.getProcessCnt(),
                        RunnableConverterModule.getErrorCnt());
                RunnableConverterModule.cntInit();
            }, 5, 10, TimeUnit.SECONDS);

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                scheduler.shutdownNow();
                RunnableConverterModule.shutdown();
                while (!RunnableConverterModule.getThreadInfo()) {
                    try { Thread.sleep(1000); } catch (InterruptedException e) { break; }
                }
            }));
        } catch (Exception e) {
            logger.error(e.getMessage(), e);
        }
    }
}
