package Kafka_Tarea_David_Martin.entrega_psp.model;

public class PaginaImpresion {

    private String titulo;
    private String contenidoPagina; // Máximo 400 chars
    private int numeroPagina;
    private int totalPaginas;
    // Nota: Aquí ya NO incluimos el 'sender' por requisito del enunciado

    public PaginaImpresion() {
    }

    public PaginaImpresion(String titulo, String contenidoPagina, int numeroPagina, int totalPaginas) {
        this.titulo = titulo;
        this.contenidoPagina = contenidoPagina;
        this.numeroPagina = numeroPagina;
        this.totalPaginas = totalPaginas;
    }

    // Getters y Setters
    public String getTitulo() { return titulo; }
    public void setTitulo(String titulo) { this.titulo = titulo; }

    public String getContenidoPagina() { return contenidoPagina; }
    public void setContenidoPagina(String contenidoPagina) { this.contenidoPagina = contenidoPagina; }

    public int getNumeroPagina() { return numeroPagina; }
    public void setNumeroPagina(int numeroPagina) { this.numeroPagina = numeroPagina; }

    public int getTotalPaginas() { return totalPaginas; }
    public void setTotalPaginas(int totalPaginas) { this.totalPaginas = totalPaginas; }
    
    @Override
    public String toString() {
        return "PaginaImpresion [" + numeroPagina + "/" + totalPaginas + "] Titulo: " + titulo;
    }
}