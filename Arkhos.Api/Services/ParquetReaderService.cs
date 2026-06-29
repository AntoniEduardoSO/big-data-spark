using Parquet;
using Parquet.Data;
using Arkhos.Api.Models;
using Parquet.Schema;

namespace Arkhos.Api.Services;

public class ParquetReaderService
{
    private readonly string _basePath;

    public ParquetReaderService(IConfiguration configuration)
    {
        // Vai buscar o caminho da pasta processed no appsettings.json
        _basePath = configuration["DataSettings:ProcessedPath"] 
                    ?? throw new ArgumentNullException("Caminho dos dados não configurado.");
    }

    public async Task<List<SchoolInfo>> GetSchoolInfoAsync(int ano)
    {
        // O Spark salva usando partições, então o caminho incluirá "ano=YYYY"
        var folderPath = Path.Combine(_basePath, "school_info", $"ano={ano}");
        var results = new List<SchoolInfo>();

        if (!Directory.Exists(folderPath)) return results;

        var parquetFiles = Directory.GetFiles(folderPath, "*.parquet");

        foreach (var file in parquetFiles)
        {
            using Stream fileStream = File.OpenRead(file);
            await using ParquetReader parquetReader = await ParquetReader.CreateAsync(fileStream);
            
            // 1. Extrai todos os campos do schema do arquivo
            DataField[] dataFields = parquetReader.Schema.GetDataFields();

            // 2. Mapeia os campos pelo nome (Garante que vai ler certo independente da ordem do Spark)
            DataField idEscolaField = dataFields.First(f => f.Name == "id_escola");
            DataField nomeEscolaField = dataFields.First(f => f.Name == "nome_escola");
            DataField enderecoField = dataFields.First(f => f.Name == "endereco");
            DataField telefoneField = dataFields.First(f => f.Name == "telefone");

            for (int i = 0; i < parquetReader.RowGroupCount; i++)
            {
                using ParquetRowGroupReader groupReader = parquetReader.OpenRowGroupReader(i);
                
                int rowCount = (int)groupReader.RowCount;

                // 3. Pré-aloca os arrays na memória com o tamanho exato de linhas do bloco
                // Nota: O Spark pode inferir id_escola como string. Se der erro de conversão, mude para string[]
                string[] ids = new string[rowCount]; 
                string[] nomes = new string[rowCount];
                string[] enderecos = new string[rowCount];
                string[] telefones = new string[rowCount];

                // 4. Lê os dados preenchendo os arrays diretamente (Muito mais rápido e usa menos RAM)
                await groupReader.ReadAsync(idEscolaField, ids);
                await groupReader.ReadAsync(nomeEscolaField, nomes);
                await groupReader.ReadAsync(enderecoField, enderecos);
                await groupReader.ReadAsync(telefoneField, telefones);

                // 5. Varre os arrays montando a nossa lista de objetos
                for (int row = 0; row < rowCount; row++)
                {
                    results.Add(new SchoolInfo
                    {
                        Ano = ano,
                        IdEscola = ids[row],
                        NomeEscola = nomes[row],
                        Endereco = enderecos[row],
                        Telefone = telefones[row]
                    });
                }
            }
        }

        return results;
    }
}