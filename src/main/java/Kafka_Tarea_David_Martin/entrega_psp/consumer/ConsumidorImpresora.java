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

import Kafka_Tarea_David_Martin.entrega_psp.model.PaginaImpresion;
import Kafka_Tarea_David_Martin.entrega_psp.util.ConstantesKafka;

public class ConsumidorImpresora implements Runnable {

    private final KafkaConsumer<String, String> consumer;
    private final String nombreImpresora;
    private final String carpetaSalida;
    private final ObjectMapper objectMapper;

    // Constructor configurable
    public ConsumidorImpresora(String nombreImpresora, String topic, String grupoConsumo) {
        this.nombreImpresora = nombreImpresora;
        this.carpetaSalida = "C:/hilos/impresoras/" + nombreImpresora; // Ruta simulada
        
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ConstantesKafka.SERVIDOR_KAFKA);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, grupoConsumo);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        this.consumer = new KafkaConsumer<>(props);
        this.consumer.subscribe(Collections.singletonList(topic));
        this.objectMapper = new ObjectMapper();
    }

    @Override
    public void run() {
        System.out.println("--> " + nombreImpresora + ": Lista para imprimir.");
        try {
            Files.createDirectories(Paths.get(carpetaSalida));
            
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        PaginaImpresion pagina = objectMapper.readValue(record.value(), PaginaImpresion.class);
                        
                        // SIMULACION DE IMPRESION (Tiempo de espera)
                        System.out.println("    (" + nombreImpresora + ") Imprimiendo pág " + pagina.getNumeroPagina() + "...");
                        Thread.sleep(1500); // Tarda 1.5 segundos por página
                        
                        // Guardar resultado "impreso" en fichero
                        String fileName = "P" + pagina.getNumeroPagina() + "_" + System.currentTimeMillis() + ".txt";
                        String contenidoFinal = "=== " + pagina.getTitulo() + " ===\n\n" + pagina.getContenidoPagina();
                        
                        Files.write(
                            Paths.get(carpetaSalida, fileName), 
                            contenidoFinal.getBytes(), 
                            StandardOpenOption.CREATE
                        );
                        
                    } catch (Exception e) {
                        System.err.println("Error imprimiendo en " + nombreImpresora + ": " + e.getMessage());
                    }
                }
            }
        } catch (IOException e) {
            e.printStackTrace();
        } finally {
            consumer.close();
        }
    }
}