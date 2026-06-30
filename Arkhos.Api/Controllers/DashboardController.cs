using Microsoft.AspNetCore.Mvc;
using Arkhos.Api.Services;
using Arkhos.Api.Models;

namespace Arkhos.Api.Controllers;

[ApiController]
[Route("api/[controller]")]
public class DashboardController : ControllerBase
{
    private readonly ParquetReaderService _parquetService;

    public DashboardController(ParquetReaderService parquetService)
    {
        _parquetService = parquetService;
    }

    [HttpGet("resumo-matriculas/{ano}")]
    public async Task<IActionResult> GetResumoMatriculas(int ano)
    {
        try
        {
            var data = await _parquetService.GetEnrollmentSummaryAsync(ano);
            return Ok(data);
        }
        catch (Exception ex)
        {
            return StatusCode(500, $"Erro interno: {ex.Message}");
        }
    }

    [HttpGet("resumo-crescimento")]
    public async Task<IActionResult> GetResumoCrescimento()
    {
        try
        {
            var historico = new List<DashboardSummary>();

            // Varre todos os anos do nosso dataset
            for (int ano = 2017; ano <= 2025; ano++)
            {
                var data = await _parquetService.GetEnrollmentSummaryAsync(ano);

                // Só adiciona se o ano tiver dados válidos processados
                if (data.TotalInfantil > 0 || data.TotalMedio > 0)
                {
                    historico.Add(data);
                }
            }

            return Ok(historico);
        }
        catch (Exception ex)
        {
            return StatusCode(500, $"Erro interno: {ex.Message}");
        }
    }

    [HttpGet("resumo-evasao")]
    public async Task<IActionResult> GetEvasaoAbsoluta()
    {
        try
        {
            var historico = new List<EvasaoSummary>();
            int totalAnoAnterior = 0;

            // Varre desde o início para ter a base de cálculo ano-a-ano
            for (int ano = 2017; ano <= 2025; ano++)
            {
                // Reaproveitamos o método que já criámos antes!
                var data = await _parquetService.GetEnrollmentSummaryAsync(ano);
                int totalAtual = data.TotalInfantil + data.TotalFundamentalAI + data.TotalFundamentalAF + data.TotalMedio;

                if (totalAtual > 0)
                {
                    int evasao = 0;

                    // Se o ano anterior for maior que o atual, houve evasão
                    if (totalAnoAnterior > 0 && totalAnoAnterior > totalAtual)
                    {
                        evasao = totalAnoAnterior - totalAtual;
                    }

                    historico.Add(new EvasaoSummary
                    {
                        Ano = ano,
                        TotalMatriculas = totalAtual,
                        EvasaoAbsoluta = evasao
                    });

                    // Atualiza a base para o próximo ciclo do loop
                    totalAnoAnterior = totalAtual;
                }
            }
            return Ok(historico);
        }
        catch (Exception ex)
        {
            return StatusCode(500, $"Erro interno: {ex.Message}");
        }
    }

    [HttpGet("resumo-series")]
    public async Task<IActionResult> GetResumoSeries()
    {
        try
        {
            var historico = new List<SeriesSummary>();

            // O INEP só passou a mapear essas colunas a partir de 2023
            for (int ano = 2023; ano <= 2025; ano++)
            {
                var data = await _parquetService.GetSeriesSummaryAsync(ano);

                // Validação simples para garantir que o ano processou dados
                if (data.Fund1 > 0 || data.Med1 > 0)
                {
                    historico.Add(data);
                }
            }
            return Ok(historico);
        }
        catch (Exception ex)
        {
            return StatusCode(500, $"Erro interno: {ex.Message}");
        }
    }

    [HttpGet("mapa-evasao")]
    public async Task<IActionResult> GetMapaEvasao()
    {
        try
        {
            var dados = await _parquetService.GetSchoolHeatmapAsync();
            return Ok(dados);
        }
        catch (Exception ex)
        {
            return StatusCode(500, $"Erro interno: {ex.Message}");
        }
    }

    [HttpGet("kpi")]
    public async Task<IActionResult> GetKpi()
    {
        var dados = await _parquetService.GetDashboardKpiAsync(2025);

        return Ok(dados);
    }

    [HttpGet("top-municipios")]
    public async Task<IActionResult> GetTopMunicipios()
    {
        return Ok(await _parquetService.GetEvasaoPorMunicipioAsync());
    }

    [HttpGet("pipeline")]
    public async Task<IActionResult> Pipeline()
    {
        return Ok(await _parquetService.GetPipelineSummaryAsync());
    }

}