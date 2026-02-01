package Kafka_Tarea_David_Martin.entrega_psp.model;

// POJO simple para recibir el mensaje del empleado
public class DocumentoEntrada {
    
    private String titulo;
    private String documento; // El texto largo
    private String tipo;      // "B/N" o "Color"
    private String sender;    // Nombre del empleado

    // Constructor vacío (necesario para que Jackson pueda crear el objeto desde JSON)
    public DocumentoEntrada() {
    }

    // Constructor con campos
    public DocumentoEntrada(String titulo, String documento, String tipo, String sender) {
        this.titulo = titulo;
        this.documento = documento;
        this.tipo = tipo;
        this.sender = sender;
    }

    // Getters y Setters
    public String getTitulo() { return titulo; }
    public void setTitulo(String titulo) { this.titulo = titulo; }

    public String getDocumento() { return documento; }
    public void setDocumento(String documento) { this.documento = documento; }

    public String getTipo() { return tipo; }
    public void setTipo(String tipo) { this.tipo = tipo; }

    public String getSender() { return sender; }
    public void setSender(String sender) { this.sender = sender; }

    @Override
    public String toString() {
        return "DocumentoEntrada [sender=" + sender + ", titulo=" + titulo + ", tipo=" + tipo + "]";
    }
}