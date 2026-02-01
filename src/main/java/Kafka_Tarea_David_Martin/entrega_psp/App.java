package Kafka_Tarea_David_Martin.entrega_psp;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import Kafka_Tarea_David_Martin.entrega_psp.consumer.ConsumidorArchivador;
import Kafka_Tarea_David_Martin.entrega_psp.consumer.ConsumidorImpresora;
import Kafka_Tarea_David_Martin.entrega_psp.consumer.ConsumidorTransformador;
import Kafka_Tarea_David_Martin.entrega_psp.producer.ProductorEmpleados;
import Kafka_Tarea_David_Martin.entrega_psp.util.ConstantesKafka;

public class App {
    public static void main(String[] args) {
        System.out.println("=== SISTEMA DE IMPRESION INICIADO ===");

        // Creamos un pool de 10 hilos para ejecutar todo en paralelo
        ExecutorService executor = Executors.newFixedThreadPool(10);

        // 1. Arrancar las IMPRESORAS (Consumidores finales)
        // Dos impresoras a Color
        executor.submit(new ConsumidorImpresora("Impresora-COLOR-1", ConstantesKafka.TOPIC_COLOR, "grupo-impresoras-color"));
        executor.submit(new ConsumidorImpresora("Impresora-COLOR-2", ConstantesKafka.TOPIC_COLOR, "grupo-impresoras-color"));

        // Tres impresoras B/N
        executor.submit(new ConsumidorImpresora("Impresora-BN-1", ConstantesKafka.TOPIC_BN, "grupo-impresoras-bn"));
        executor.submit(new ConsumidorImpresora("Impresora-BN-2", ConstantesKafka.TOPIC_BN, "grupo-impresoras-bn"));
        executor.submit(new ConsumidorImpresora("Impresora-BN-3", ConstantesKafka.TOPIC_BN, "grupo-impresoras-bn"));

        // 2. Arrancar los PROCESADORES INTERMEDIOS
        executor.submit(new ConsumidorArchivador());     // Guarda el backup
        executor.submit(new ConsumidorTransformador());  // Divide y reparte

        // 3. Arrancar al EMPLEADO (Productor)
        // Esperamos 2 segundos para que los consumidores arranquen bien antes de enviar datos
        try { Thread.sleep(2000); } catch (InterruptedException e) {}
        
        ProductorEmpleados jefe = new ProductorEmpleados();
        executor.submit(jefe);

        // Este bloque sirve para apagar todo limpiamente si detienes el programa
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Apagando sistema...");
            jefe.detener();
            executor.shutdownNow();
            try {
                if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                    System.err.println("Forzando apagado...");
                }
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }));
    }
}