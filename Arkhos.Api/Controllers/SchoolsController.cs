using Microsoft.AspNetCore.Mvc;
using Arkhos.Api.Services;

namespace Arkhos.Api.Controllers;

[ApiController]
[Route("api/[controller]")]
public class SchoolsController : ControllerBase
{
    private readonly ParquetReaderService _parquetService;

    public SchoolsController(ParquetReaderService parquetService)
    {
        _parquetService = parquetService;
    }

    [HttpGet("info/{ano}")]
    public async Task<IActionResult> GetSchoolInfo(int ano)
    {
        try
        {
            var data = await _parquetService.GetSchoolInfoAsync(ano);
            
            if (!data.Any()) return NotFound($"Nenhum dado encontrado para o ano {ano}.");
            
            // Para não travar o navegador testando, retornamos apenas as 50 primeiras
            return Ok(data.Take(50)); 
        }
        catch (Exception ex)
        {
            return StatusCode(500, $"Erro interno: {ex.Message}");
        }
    }
}