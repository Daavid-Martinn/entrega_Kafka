Sistema de Gestión de Colas de Impresión con Apache KafkaEste proyecto implementa un sistema de mensajería distribuido para gestionar una cola de impresión empresarial compleja. Utiliza Java, Maven y Apache Kafka para procesar, transformar y enrutar trabajos de impresión de forma paralela y escalable.

Descripción del Proyecto
El sistema simula un entorno donde múltiples empleados envían documentos para imprimir. El sistema debe cumplir con los siguientes requisitos críticos:Archivado: Guardar el documento original sin modificar.Transformación: Dividir el documento en páginas de 400 caracteres y anonimizar el envío (eliminar remitente).Enrutamiento: Dirigir el trabajo a colas de Color o Blanco/Negro (B/N).Paralelismo: Procesar la impresión con múltiples impresoras simultáneas (2 Color, 3 B/N).

Arquitectura y Diseño de Tópicos
El sistema se basa en una arquitectura Pub/Sub utilizando tres tópicos principales en Kafka.Mapa de Tópicos (Topics)TópicoParticionesPropósitoConsumidoresprint-jobs-input1Entrada de documentos JSON crudos ("Raw").Archivador (Guarda backup)Transformador (Procesa y reenvía)print-jobs-color2Cola exclusiva para impresiones a color. Tiene 2 particiones para alimentar a las 2 impresoras físicas simultáneamente.Impresoras Color (x2 hilos)print-jobs-bw3Cola exclusiva para impresiones B/N. Tiene 3 particiones para alimentar a las 3 impresoras físicas simultáneamente.Impresoras B/N (x3 hilos)Flujo de DatosProducer: Empleado envía JSON {titulo, documento, tipo, sender} a print-jobs-input.Consumer Group "Archivadores": Lee de input y guarda en disco C:/hilos/archivado/{sender}/.Consumer Group "Transformadores":Lee de input en paralelo al archivador.Divide el texto en páginas.Elimina el campo sender.Produce nuevos mensajes hacia print-jobs-color o print-jobs-bw.Consumer Group "Impresoras": Leen de sus colas respectivas y simulan la impresión en C:/hilos/impresoras/.

Guía de Puesta en Marcha (Entorno de Desarrollo)PrerrequisitosJava JDK 17 o superior.Apache Maven.Docker y Docker Compose (Recomendado para Kafka).Eclipse IDE (Opcional).1. Levantar la Infraestructura (Kafka)El proyecto incluye un archivo docker-compose.yml. Desde la raíz del proyecto, ejecuta:Bashdocker-compose up -d
Esto iniciará Zookeeper en el puerto 2181 y Kafka en el 9092.2. Creación de Tópicos (Paso Crítico)Para garantizar el paralelismo correcto (2 impresoras color, 3 B/N), no dejes que Kafka cree los tópicos automáticamente. Ejecuta estos comandos para crearlos con las particiones correctas:Opción A: Desde Docker (Recomendado)Bashdocker exec -it kafka kafka-topics --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic print-jobs-input
docker exec -it kafka kafka-topics --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 2 --topic print-jobs-color
docker exec -it kafka kafka-topics --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 3 --topic print-jobs-bw
3. Ejecución del ProyectoImporta el proyecto en Eclipse/IntelliJ como "Maven Project".Haz un Maven Update para descargar las dependencias (kafka-clients, jackson-databind).Ejecuta la clase principal: src/main/java/.../App.java.🛠 Manual de Operaciones (Mantenimiento)Esta sección es para el implantador o administrador del sistema.¿Dónde están los archivos?El sistema generará carpetas locales en la ruta configurada (por defecto en Windows):Backups: C:/hilos/archivado/Salida Impresión: C:/hilos/impresoras/Reinicio Completo y Limpieza (Reset Factory)Si necesitas limpiar todas las colas de mensajes y empezar de cero (borrar trabajos pendientes):Detener la aplicación Java.Destruir los contenedores y volúmenes de Docker:Esto borrará todos los datos de Kafka.Bashdocker-compose down -v
Volver a levantar:Bashdocker-compose up -d
Recrear los tópicos (Ver paso 2 de la sección anterior).Monitoreo de ColasPara ver cuántos mensajes hay pendientes en cada cola, utiliza este comando dentro del contenedor Docker:Bash# Ver estado de grupos de consumo (Lag)
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --all-groups
Busca la columna LAG. Si es mayor a 0, significa que hay documentos esperando a ser impresos o archivados.

Estructura del ProyectoPlaintextsrc/main/java/Kafka_Tarea_David_Martin/entrega_psp
├── App.java                   # Entry Point. Orquesta los hilos.
├── model/                     # POJOs (Estructuras de datos JSON)
│   ├── DocumentoEntrada.java
│   └── PaginaImpresion.java
├── producer/
│   └── ProductorEmpleados.java # Generador de carga (Simulador)
├── consumer/
│   ├── ConsumidorArchivador.java    # Guarda raw data
│   ├── ConsumidorTransformador.java # Router y Splitter
│   └── ConsumidorImpresora.java     # Simulador de Hardware
└── util/
    └── ConstantesKafka.java   # Configuración centralizada
AutorProyecto 
David Martín.
