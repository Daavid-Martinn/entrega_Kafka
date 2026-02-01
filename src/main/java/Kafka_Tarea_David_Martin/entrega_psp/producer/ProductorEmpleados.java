package Kafka_Tarea_David_Martin.entrega_psp.producer;

import java.util.Properties;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import com.fasterxml.jackson.databind.ObjectMapper;

// Estos son los dos imports que suelen fallar si no están exactos:
import Kafka_Tarea_David_Martin.entrega_psp.model.DocumentoEntrada;
import Kafka_Tarea_David_Martin.entrega_psp.util.ConstantesKafka;

public class ProductorEmpleados implements Runnable {

    private final KafkaProducer<String, String> producer;
    private final ObjectMapper objectMapper;
    private final Random random;
    private boolean activo = true;

    public ProductorEmpleados() {
        Properties props = new Properties();
        // Usamos la constante que acabas de arreglar
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, ConstantesKafka.SERVIDOR_KAFKA);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        this.producer = new KafkaProducer<>(props);
        this.objectMapper = new ObjectMapper();
        this.random = new Random();
    }

    @Override
    public void run() {
        System.out.println("--> EMPLEADOS: Sistema de envío iniciado.");
        String[] empleados = {"Miguel Goyena", "Ana Perez", "David Martin", "Lucia Garcia"};
        
        try {
            while (activo) {
                String sender = empleados[random.nextInt(empleados.length)];
                String tipo = random.nextBoolean() ? "Color" : "B/N";
                String titulo = "Informe " + System.currentTimeMillis();
                String textoLargo = generarTextoLargo();

                // Usamos la clase del modelo
                DocumentoEntrada doc = new DocumentoEntrada(titulo, textoLargo, tipo, sender);

                String jsonMensaje = objectMapper.writeValueAsString(doc);

                ProducerRecord<String, String> record = new ProducerRecord<>(
                        ConstantesKafka.TOPIC_ENTRADA, 
                        sender, 
                        jsonMensaje
                );

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("Error enviando: " + exception.getMessage());
                    } else {
                        System.out.println("--> [Empleado: " + sender + "] envió doc: " + titulo + " (" + tipo + ")");
                    }
                });

                TimeUnit.SECONDS.sleep(random.nextInt(4) + 2);
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            producer.close();
        }
    }

    private String generarTextoLargo() {
        StringBuilder sb = new StringBuilder();
        sb.append("Este es un documento importante de la empresa. ");
        for (int i = 0; i < 20; i++) {
            sb.append("Texto de relleno para simular contenido de la página número " + i + ". ");
        }
        return sb.toString();
    }
    
    public void detener() {
        this.activo = false;
    }
}