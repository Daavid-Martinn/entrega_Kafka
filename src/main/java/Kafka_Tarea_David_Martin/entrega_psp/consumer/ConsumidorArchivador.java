package Kafka_Tarea_David_Martin.entrega_psp.consumer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import com.fasterxml.jackson.databind.ObjectMapper;

import Kafka_Tarea_David_Martin.entrega_psp.model.DocumentoEntrada;
import Kafka_Tarea_David_Martin.entrega_psp.util.ConstantesKafka;

public class ConsumidorArchivador implements Runnable {

    private final KafkaConsumer<String, String> consumer;
    private final ObjectMapper objectMapper;
    private final String BASE_PATH = "C:/hilos/archivado"; // O la ruta que prefieras

    public ConsumidorArchivador() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ConstantesKafka.SERVIDOR_KAFKA);
        // IMPORTANTE: Group ID único para los archivadores
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "grupo-archivadores");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        this.consumer = new KafkaConsumer<>(props);
        this.consumer.subscribe(Collections.singletonList(ConstantesKafka.TOPIC_ENTRADA));
        this.objectMapper = new ObjectMapper();
    }

    @Override
    public void run() {
        System.out.println("--> ARCHIVADOR: Iniciado y esperando mensajes...");
        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        // Deserializamos solo para obtener el sender y crear la carpeta
                        DocumentoEntrada doc = objectMapper.readValue(record.value(), DocumentoEntrada.class);
                        
                        // 1. Crear directorio por sender
                        String senderPath = BASE_PATH + "/" + doc.getSender();
                        Files.createDirectories(Paths.get(senderPath));
                        
                        // 2. Guardar el JSON crudo en un fichero
                        String fileName = "doc_" + System.currentTimeMillis() + ".json";
                        Files.write(
                            Paths.get(senderPath, fileName), 
                            record.value().getBytes(), 
                            StandardOpenOption.CREATE
                        );
                        
                        System.out.println("--> [Archivado] Guardado backup de: " + doc.getSender());
                        
                    } catch (IOException e) {
                        System.err.println("Error archivando: " + e.getMessage());
                    }
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            consumer.close();
        }
    }
}