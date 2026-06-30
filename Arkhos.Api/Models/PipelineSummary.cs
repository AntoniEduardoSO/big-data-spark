

namespace Arkhos.Api.Models;

public class PipelineSummary
{
    public long TotalLinhas { get; set; }

    public int TotalArquivos { get; set; }

    public double TotalGB { get; set; }

    public int TotalAnos { get; set; }

    public int TotalEscolas { get; set; }
    public int AnoInicial { get; set; }
    public double VolumeProcessadoGB { get; set; }

    public int AnoFinal { get; set; }

    public string Formato { get; set; } = "Apache Parquet";

    public string Engine { get; set; } = "Apache Spark 3.5";
}