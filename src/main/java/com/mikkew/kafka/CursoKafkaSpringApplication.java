package com.mikkew.kafka;

import java.util.List;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;

@SpringBootApplication
public class CursoKafkaSpringApplication implements CommandLineRunner {
	
	private KafkaTemplate<String, String> kafkaTemplate;
	
	@Autowired
	private MeterRegistry meterRegistry;
	
//	private KafkaListenerEndpointRegistry registry;
	
	private static final Logger log = LoggerFactory.getLogger(CursoKafkaSpringApplication.class);
	
//	public CursoKafkaSpringApplication(
//			KafkaTemplate<String, String> kafkaTemplate,
//			KafkaListenerEndpointRegistry registry) {
//		this.kafkaTemplate = kafkaTemplate;
//		this.registry = registry;
//	}
	
	public CursoKafkaSpringApplication(KafkaTemplate<String, String> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	@KafkaListener(
			id = "mikkewId",
			autoStartup = "true",
			topics = "mikkew-topic", 
			containerFactory = "listenerContainerFactory", 
			groupId = "mikkew-group",
			properties = {
					"max.poll.interval.ms:4000",
					"max.poll.records:10"
			}
	)
	public void listen (List<ConsumerRecord<String, String>> messages) {
		log.info("Start reading messages");
		for (ConsumerRecord<String, String> message : messages) {
			log.info("Partition = {}, Offset = {}, Key = {}, Value = {}", 
					message.partition(), message.offset(), message.key(), message.value());
		}
		log.info("Batch complete");
	}

	public static void main(String[] args) {
		SpringApplication.run(CursoKafkaSpringApplication.class, args);
	}
	
	@Scheduled(fixedDelay = 2000, initialDelay = 5000)
	public void sendKafkaMessages() {
		for (int i = 0; i < 200; i++) {
			kafkaTemplate.send("mikkew-topic", String.valueOf(i) , String.format("Sample message %d", i));
		}
	}
	
	@Scheduled(fixedDelay = 2000, initialDelay = 500)
	public void printMetrics() {
		List<Meter> metrics = meterRegistry.getMeters();
		for(Meter metric : metrics) {
			log.info("Meter = {}, Value = {}", metric.getId().getName());
		}
		
		double count = meterRegistry.get("kafka.producer.record.send.total").functionCounter().count();
		log.info("Count {}", count);
	}

	@Override
	public void run(String... args) throws Exception {
//		CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send("mikkew-topic", "Sample message");
//		future.whenComplete((result, ex) -> {
//			if (ex == null) {
//	            log.info("Message sent to offset: {}", result.getRecordMetadata().offset());
//	        } else {
//	            log.error("Error sending message", ex);
//	        }
//		});
//		kafkaTemplate.send("mikkew-topic", "Sample message").get(100, TimeUnit.MILLISECONDS);
//		for (int i = 0; i < 100; i++) {
//			kafkaTemplate.send("mikkew-topic", String.valueOf(i) , String.format("Sample message %d", i));
//		}
//		
//		log.info("Waiting to start");
//		Thread.sleep(5000);
//		
//		log.info("Starting");
//		registry.getListenerContainer("mikkewId").start();
//		Thread.sleep(5000);
//		registry.getListenerContainer("mikkewId").stop();
	}

}
