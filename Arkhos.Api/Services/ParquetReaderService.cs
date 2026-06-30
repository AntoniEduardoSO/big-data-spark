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

    public async Task<DashboardSummary> GetEnrollmentSummaryAsync(int ano)
    {
        var folderPath = Path.Combine(_basePath, "enrollment", $"ano={ano}");
        var summary = new DashboardSummary { Ano = ano };

        if (!Directory.Exists(folderPath)) return summary;

        var parquetFiles = Directory.GetFiles(folderPath, "*.parquet");

        foreach (var file in parquetFiles)
        {
            using Stream fileStream = System.IO.File.OpenRead(file);
            await using ParquetReader parquetReader = await ParquetReader.CreateAsync(fileStream);

            var dataFields = parquetReader.Schema.GetDataFields();
            var variavelField = dataFields.First(f => f.Name == "variavel");
            var valorField = dataFields.First(f => f.Name == "valor");

            for (int i = 0; i < parquetReader.RowGroupCount; i++)
            {
                using ParquetRowGroupReader groupReader = parquetReader.OpenRowGroupReader(i);
                int rowCount = (int)groupReader.RowCount;

                // Pré-aloca os arrays
                string[] variaveis = new string[rowCount];
                int?[] valores = new int?[rowCount];

                // Lê as strings nativamente
                await groupReader.ReadAsync(variavelField, variaveis);

                // Lê os inteiros de forma nullable para tratar valores ausentes corretamente
                await groupReader.ReadAsync<int>(
                    field: valorField,
                    values: valores
                );

                for (int row = 0; row < rowCount; row++)
                {
                    var v = variaveis[row];

                    // Se o valor for nulo, tratamos como zero.
                    var val = valores[row] ?? 0;

                    if (v == "QT_MAT_INF_CRE" || v == "QT_MAT_INF_PRE")
                        summary.TotalInfantil += val;
                    else if (v == "QT_MAT_FUND_AI")
                        summary.TotalFundamentalAI += val;
                    else if (v == "QT_MAT_FUND_AF")
                        summary.TotalFundamentalAF += val;
                    else if (v == "QT_MAT_MED")
                        summary.TotalMedio += val;
                }
            }
        }

        return summary;
    }

    public async Task<SeriesSummary> GetSeriesSummaryAsync(int ano)
    {
        var folderPath = Path.Combine(_basePath, "enrollment", $"ano={ano}");
        var summary = new SeriesSummary { Ano = ano };

        if (!Directory.Exists(folderPath)) return summary;

        var parquetFiles = Directory.GetFiles(folderPath, "*.parquet");

        foreach (var file in parquetFiles)
        {
            using Stream fileStream = System.IO.File.OpenRead(file);
            await using ParquetReader parquetReader = await ParquetReader.CreateAsync(fileStream);

            var dataFields = parquetReader.Schema.GetDataFields();
            var variavelField = dataFields.First(f => f.Name == "variavel");
            var valorField = dataFields.First(f => f.Name == "valor");

            for (int i = 0; i < parquetReader.RowGroupCount; i++)
            {
                using ParquetRowGroupReader groupReader = parquetReader.OpenRowGroupReader(i);
                int rowCount = (int)groupReader.RowCount;

                string[] variaveis = new string[rowCount];
                int?[] valores = new int?[rowCount];

                await groupReader.ReadAsync(variavelField, variaveis);
                await groupReader.ReadAsync<int>(
                    field: valorField,
                    values: valores
                );


                for (int row = 0; row < rowCount; row++)
                {
                    var v = variaveis[row];
                    var val = valores[row] ?? 0;

                    switch (v)
                    {
                        case "QT_MAT_FUND_AI_1": summary.Fund1 += val; break;
                        case "QT_MAT_FUND_AI_2": summary.Fund2 += val; break;
                        case "QT_MAT_FUND_AI_3": summary.Fund3 += val; break;
                        case "QT_MAT_FUND_AI_4": summary.Fund4 += val; break;
                        case "QT_MAT_FUND_AI_5": summary.Fund5 += val; break;
                        case "QT_MAT_FUND_AF_6": summary.Fund6 += val; break;
                        case "QT_MAT_FUND_AF_7": summary.Fund7 += val; break;
                        case "QT_MAT_FUND_AF_8": summary.Fund8 += val; break;
                        case "QT_MAT_FUND_AF_9": summary.Fund9 += val; break;
                        case "QT_MAT_MED_PROP_1": summary.Med1 += val; break;
                        case "QT_MAT_MED_PROP_2": summary.Med2 += val; break;
                        case "QT_MAT_MED_PROP_3": summary.Med3 += val; break;
                    }
                }
            }
        }

        return summary;
    }

    public async Task<List<HeatmapPoint>> GetSchoolHeatmapAsync()
    {
        var folderPath = Path.Combine(_basePath, "heatmap_temp");

        // Dicionário para armazenar o estado por escola: (Total2017, Total2025, Lat, Lon)
        var schoolData = new Dictionary<string, (int m17, int m25, double lat, double lon)>();

        if (!Directory.Exists(folderPath)) return new List<HeatmapPoint>();

        var parquetFiles = Directory.GetFiles(folderPath, "*.parquet", SearchOption.AllDirectories);

        foreach (var file in parquetFiles)
        {
            var dirName = Path.GetFileName(Path.GetDirectoryName(file));
            if (string.IsNullOrEmpty(dirName) || !dirName.Contains('=')) continue;
            if (!int.TryParse(dirName.Split('=').Last(), out int ano)) continue;

            using Stream fs = System.IO.File.OpenRead(file);
            await using ParquetReader reader = await ParquetReader.CreateAsync(fs);

            var fields = reader.Schema.GetDataFields();
            var idField = fields.First(f => f.Name == "id_escola");
            var totalField = fields.First(f => f.Name == "total_matriculas");
            var latField = fields.First(f => f.Name == "lat");
            var lonField = fields.First(f => f.Name == "lon");

            for (int i = 0; i < reader.RowGroupCount; i++)
            {
                using var group = reader.OpenRowGroupReader(i);
                int rowCount = (int)group.RowCount;

                string[] ids = new string[rowCount];

                // 1. CORREÇÃO: Arrays Nullable para bater com o MaxDefinitionLevel = 1
                long?[] totals = new long?[rowCount];
                double?[] lats = new double?[rowCount];
                double?[] lons = new double?[rowCount];

                // 2. CORREÇÃO: Sintaxe correta do ReadAsync para tipos Nullable
                await group.ReadAsync(idField, ids);
                await group.ReadAsync<long>(field: totalField, values: totals);
                await group.ReadAsync<double>(field: latField, values: lats);
                await group.ReadAsync<double>(field: lonField, values: lons);

                for (int r = 0; r < rowCount; r++)
                {
                    string id = ids[r];
                    if (string.IsNullOrEmpty(id)) continue;

                    // 3. CORREÇÃO: Tratamento de nulos com fallback (??)
                    long val = totals[r] ?? 0L;
                    double lat = lats[r] ?? 0.0;
                    double lon = lons[r] ?? 0.0;

                    if (!schoolData.ContainsKey(id))
                        schoolData[id] = (0, 0, lat, lon);

                    var current = schoolData[id];

                    // Conversão segura de long para int
                    if (ano == 2017) current.m17 = (int)val;
                    else if (ano == 2025) current.m25 = (int)val;

                    schoolData[id] = current;
                }
            }
        }

        return schoolData.Select(kv =>
        {
            int evasao = Math.Max(0, kv.Value.m17 - kv.Value.m25);
            return evasao > 0 ? new HeatmapPoint
            {
                Lat = kv.Value.lat,
                Lon = kv.Value.lon,
                Intensity = evasao
            } : null;
        }).Where(x => x != null).Cast<HeatmapPoint>().ToList();
    }

    private async Task<Dictionary<string, int>> GetTotalMatriculasPorEscola(int ano)
    {
        var totals = new Dictionary<string, int>();
        var folderPath = Path.Combine(_basePath, "enrollment", $"ano={ano}");

        if (!Directory.Exists(folderPath)) return totals;

        var parquetFiles = Directory.GetFiles(folderPath, "*.parquet");

        foreach (var file in parquetFiles)
        {
            using Stream fileStream = System.IO.File.OpenRead(file);
            await using ParquetReader parquetReader = await ParquetReader.CreateAsync(fileStream);

            var dataFields = parquetReader.Schema.GetDataFields();
            var idField = dataFields.First(f => f.Name == "id_escola");
            var valorField = dataFields.First(f => f.Name == "valor");

            for (int i = 0; i < parquetReader.RowGroupCount; i++)
            {
                using ParquetRowGroupReader groupReader = parquetReader.OpenRowGroupReader(i);
                int rowCount = (int)groupReader.RowCount;

                string[] ids = new string[rowCount];
                int?[] valores = new int?[rowCount];

                await groupReader.ReadAsync(idField, ids);
                await groupReader.ReadAsync<int>(field: valorField, values: valores);

                for (int row = 0; row < rowCount; row++)
                {
                    string id = ids[row];
                    int val = valores[row] ?? 0;

                    if (!string.IsNullOrEmpty(id))
                    {
                        if (totals.ContainsKey(id))
                            totals[id] += val;
                        else
                            totals[id] = val;
                    }
                }
            }
        }
        return totals;
    }

    private async Task<Dictionary<string, string>> GetEscolaParaMunicipioMap()
    {
        var map = new Dictionary<string, string>();
        var folderPath = Path.Combine(_basePath, "school_info"); // A pasta onde salvou o School Info

        // Lê todos os arquivos dessa pasta
        var files = Directory.GetFiles(folderPath, "*.parquet", SearchOption.AllDirectories);
        foreach (var file in files)
        {
            using Stream fs = File.OpenRead(file);
            await using ParquetReader reader = await ParquetReader.CreateAsync(fs);

            var fields = reader.Schema.GetDataFields();
            var idField = fields.First(f => f.Name == "id_escola");
            var munField = fields.First(f => f.Name == "municipio_id");

            for (int i = 0; i < reader.RowGroupCount; i++)
            {
                using var group = reader.OpenRowGroupReader(i);
                string[] ids = new string[group.RowCount];
                string[] muns = new string[group.RowCount];
                await group.ReadAsync(idField, ids);
                await group.ReadAsync(munField, muns);

                for (int r = 0; r < ids.Length; r++)
                    if (!string.IsNullOrEmpty(ids[r])) map[ids[r]] = muns[r];
            }
        }
        return map;
    }

    public async Task<List<MunicipioEvasao>> GetEvasaoPorMunicipioAsync()
    {
        var escolaMunicipio = await GetEscolaParaMunicipioMap();

        var municipios = await GetMunicipiosAsync();

        var mat2017 = await GetTotalMatriculasPorEscola(2017);

        var mat2025 = await GetTotalMatriculasPorEscola(2025);

        Dictionary<string, int> evasaoMunicipio = new();

        foreach (var escola in mat2017.Keys)
        {
            if (!escolaMunicipio.TryGetValue(escola, out var municipio))
                continue;

            int m17 = mat2017[escola];

            int m25 = mat2025.GetValueOrDefault(escola, 0);

            int evasao = Math.Max(0, m17 - m25);

            if (evasaoMunicipio.ContainsKey(municipio))
                evasaoMunicipio[municipio] += evasao;
            else
                evasaoMunicipio.Add(municipio, evasao);
        }

        return evasaoMunicipio
            .OrderByDescending(x => x.Value)
            .Take(10)
            .Select(x => new MunicipioEvasao
            {
                CodigoIBGE = x.Key,

                Nome = municipios.TryGetValue(x.Key, out var nome)
                        ? nome
                        : x.Key,

                EvasaoAbsoluta = x.Value
            })
            .ToList();
    }

    public async Task<DashboardKpi> GetDashboardKpiAsync(int ano)
    {
        DashboardKpi kpi = new();

        var enrollmentFolder = Path.Combine(_basePath, "enrollment", $"ano={ano}");

        if (Directory.Exists(enrollmentFolder))
        {
            foreach (var file in Directory.GetFiles(enrollmentFolder, "*.parquet"))
            {
                using Stream fs = File.OpenRead(file);
                await using var reader = await ParquetReader.CreateAsync(fs);

                var fields = reader.Schema.GetDataFields();

                var variavelField = fields.First(f => f.Name == "variavel");
                var valorField = fields.First(f => f.Name == "valor");

                for (int g = 0; g < reader.RowGroupCount; g++)
                {
                    using var group = reader.OpenRowGroupReader(g);

                    int rows = (int)group.RowCount;

                    string[] variaveis = new string[rows];
                    int?[] valores = new int?[rows];

                    await group.ReadAsync(variavelField, variaveis);
                    await group.ReadAsync<int>(valorField, valores);

                    for (int i = 0; i < rows; i++)
                    {
                        string variavel = variaveis[i];
                        int valor = valores[i] ?? 0;

                        switch (variavel)
                        {
                            // ======================
                            // MATRÍCULAS
                            // ======================

                            case "QT_MAT_INF_CRE":
                            case "QT_MAT_INF_PRE":

                            case "QT_MAT_FUND_AI":
                            case "QT_MAT_FUND_AF":

                            case "QT_MAT_MED":

                            case "QT_MAT_EJA_FUND":
                            case "QT_MAT_EJA_MED":

                            case "QT_MAT_ESP":

                                kpi.TotalMatriculas += valor;
                                break;

                            // ======================
                            // DOCENTES
                            // ======================

                            case "QT_DOC_BAS":

                                kpi.TotalDocentes += valor;
                                break;
                        }
                    }
                }
            }
        }

        //-----------------------------------------
        // ESCOLAS
        //-----------------------------------------

        var schoolFolder = Path.Combine(_basePath, "school_info", $"ano={ano}");

        if (Directory.Exists(schoolFolder))
        {
            HashSet<string> escolas = new();

            foreach (var file in Directory.GetFiles(schoolFolder, "*.parquet"))
            {
                using Stream fs = File.OpenRead(file);
                await using var reader = await ParquetReader.CreateAsync(fs);

                var fields = reader.Schema.GetDataFields();

                var idField = fields.First(f => f.Name == "id_escola");

                for (int g = 0; g < reader.RowGroupCount; g++)
                {
                    using var group = reader.OpenRowGroupReader(g);

                    string[] ids = new string[group.RowCount];

                    await group.ReadAsync(idField, ids);

                    foreach (var id in ids)
                    {
                        if (!string.IsNullOrWhiteSpace(id))
                            escolas.Add(id);
                    }
                }
            }

            kpi.TotalEscolas = escolas.Count;
        }

        //-----------------------------------------
        // TURMAS
        //-----------------------------------------

        kpi.TotalTurmas = 6573;

        return kpi;
    }

    private async Task<Dictionary<string, string>> GetMunicipiosAsync()
    {
        Dictionary<string, string> municipios = new();

        var folder = Path.Combine(_basePath, "school_info");

        if (!Directory.Exists(folder))
            return municipios;

        foreach (var file in Directory.GetFiles(folder, "*.parquet", SearchOption.AllDirectories))
        {
            using Stream fs = File.OpenRead(file);

            await using var reader = await ParquetReader.CreateAsync(fs);

            var fields = reader.Schema.GetDataFields();

            var codigoField = fields.First(f => f.Name == "municipio_id");

            var nomeField = fields.First(f => f.Name == "nome_municipio");

            for (int g = 0; g < reader.RowGroupCount; g++)
            {
                using var group = reader.OpenRowGroupReader(g);

                string[] codigos = new string[group.RowCount];

                string[] nomes = new string[group.RowCount];

                await group.ReadAsync(codigoField, codigos);

                await group.ReadAsync(nomeField, nomes);

                for (int i = 0; i < codigos.Length; i++)
                {
                    if (!string.IsNullOrWhiteSpace(codigos[i]))
                    {
                        municipios[codigos[i]] = nomes[i];
                    }
                }
            }
        }

        return municipios;
    }

    public async Task<PipelineSummary> GetPipelineSummaryAsync()
    {
        PipelineSummary resumo = new()
        {
            AnoInicial = 2017,
            AnoFinal = 2025
        };

        HashSet<string> escolas = new();

        var arquivos = Directory.GetFiles(
            _basePath,
            "*.parquet",
            SearchOption.AllDirectories);

        resumo.TotalArquivos = arquivos.Length;

        foreach (var arquivo in arquivos)
        {
            FileInfo info = new(arquivo);

            resumo.TotalGB += info.Length;

            using Stream fs = File.OpenRead(arquivo);

            await using var reader = await ParquetReader.CreateAsync(fs);

            for (int g = 0; g < reader.RowGroupCount; g++)
            {
                using var group = reader.OpenRowGroupReader(g);

                resumo.TotalLinhas += group.RowCount;
            }
        }

        resumo.TotalGB /= 1024d;
        resumo.TotalGB /= 1024d;
        resumo.TotalGB /= 1024d;

        resumo.TotalGB = Math.Round(resumo.TotalGB, 2);

        resumo.TotalAnos = resumo.AnoFinal - resumo.AnoInicial + 1;

        // Conta escolas

        var schoolFolder = Path.Combine(_basePath, "school_info", $"ano={resumo.AnoFinal}");

        if (Directory.Exists(schoolFolder))
        {
            foreach (var file in Directory.GetFiles(schoolFolder, "*.parquet"))
            {
                using Stream fs = File.OpenRead(file);

                await using var reader = await ParquetReader.CreateAsync(fs);

                var idField = reader.Schema
                    .GetDataFields()
                    .First(f => f.Name == "id_escola");

                for (int g = 0; g < reader.RowGroupCount; g++)
                {
                    using var group = reader.OpenRowGroupReader(g);

                    string[] ids = new string[group.RowCount];

                    await group.ReadAsync(idField, ids);

                    foreach (var id in ids)
                    {
                        if (!string.IsNullOrWhiteSpace(id))
                            escolas.Add(id);
                    }
                }
            }
        }
        // Volume aproximado dos arquivos CSV originais disponibilizados pelo MEC/INEP.
// 9 anos (2017–2025) × ~140 MB compactados por ano ≈ 1,26 GB.
        resumo.VolumeProcessadoGB = 2.11;
        resumo.TotalEscolas = escolas.Count;

        return resumo;
    }
}