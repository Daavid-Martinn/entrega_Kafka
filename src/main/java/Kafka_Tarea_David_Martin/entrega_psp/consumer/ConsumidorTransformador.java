package Kafka_Tarea_David_Martin.entrega_psp.consumer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import com.fasterxml.jackson.databind.ObjectMapper;

import Kafka_Tarea_David_Martin.entrega_psp.model.DocumentoEntrada;
import Kafka_Tarea_David_Martin.entrega_psp.model.PaginaImpresion;
import Kafka_Tarea_David_Martin.entrega_psp.util.ConstantesKafka;

public class ConsumidorTransformador implements Runnable {

    private final KafkaConsumer<String, String> consumer;
    private final KafkaProducer<String, String> producer;
    private final ObjectMapper objectMapper;

    public ConsumidorTransformador() {
        // 1. Configuración del CONSUMIDOR
        Properties consProps = new Properties();
        consProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ConstantesKafka.SERVIDOR_KAFKA);
        consProps.put(ConsumerConfig.GROUP_ID_CONFIG, "grupo-transformadores"); // Grupo distinto al archivador
        consProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        this.consumer = new KafkaConsumer<>(consProps);
        this.consumer.subscribe(Collections.singletonList(ConstantesKafka.TOPIC_ENTRADA));

        // 2. Configuración del PRODUCTOR (para reenviar a colas de impresión)
        Properties prodProps = new Properties();
        prodProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, ConstantesKafka.SERVIDOR_KAFKA);
        prodProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        this.producer = new KafkaProducer<>(prodProps);
        this.objectMapper = new ObjectMapper();
    }

    @Override
    public void run() {
        System.out.println("--> TRANSFORMADOR: Iniciado y procesando documentos...");
        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                
                for (ConsumerRecord<String, String> record : records) {
                    // Lógica de transformación
                    procesarMensaje(record.value());
                }
            }
        } finally {
            consumer.close();
            producer.close();
        }
    }

    private void procesarMensaje(String jsonOriginal) {
        try {
            // A. Deserializar
            DocumentoEntrada doc = objectMapper.readValue(jsonOriginal, DocumentoEntrada.class);
            String textoCompleto = doc.getDocumento();
            
            // B. Calcular páginas (bloques de 400 chars)
            int longitud = textoCompleto.length();
            int tamanoPagina = 400;
            int totalPaginas = (int) Math.ceil((double) longitud / tamanoPagina);

            // C. Determinar destino
            String topicDestino = doc.getTipo().equalsIgnoreCase("Color") 
                    ? ConstantesKafka.TOPIC_COLOR 
                    : ConstantesKafka.TOPIC_BN;

            // D. Dividir y Enviar
            for (int i = 0; i < totalPaginas; i++) {
                int start = i * tamanoPagina;
                int end = Math.min(start + tamanoPagina, longitud);
                String contenidoPagina = textoCompleto.substring(start, end);

                // Crear objeto transformado (SIN sender, como pide el enunciado)
                PaginaImpresion pagina = new PaginaImpresion(
                        doc.getTitulo(), 
                        contenidoPagina, 
                        i + 1, 
                        totalPaginas
                );

                String jsonPagina = objectMapper.writeValueAsString(pagina);

                // Enviar a la cola específica
                producer.send(new ProducerRecord<>(topicDestino, jsonPagina));
            }
            System.out.println("--> [Transformador] Procesado doc de: " + doc.getSender() + " -> " + totalPaginas + " páginas enviadas a " + topicDestino);

        } catch (Exception e) {
            System.err.println("Error en transformación: " + e.getMessage());
        }
    }
}
