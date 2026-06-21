using System.Diagnostics;
using System.IO.Compression;
using OpenQA.Selenium;
using OpenQA.Selenium.Support.UI;

namespace big_data_spark.Scrapers;

public class InepScraper
{
    private static readonly List<int> years = [2017, 2018, 2019, 2020, 2021, 2022, 2023, 2024, 2025];

    public static void WaitAndReadCsv(string ingestionFolder, int year)
    {

        var timeout = TimeSpan.FromSeconds(300);
        var stopwatch = Stopwatch.StartNew();



        while (stopwatch.Elapsed < timeout)
        {
            var downloadingFiles = Directory.GetFiles(ingestionFolder, "*.crdownload");

            if (downloadingFiles.Length > 0)
            {
                Thread.Sleep(1000);
                continue;
            }

            var files = Directory.GetFiles(ingestionFolder, $"*.zip");
            if (files.Length > 0)
            {
                var zipPath = files[0];
                bool extracted = false;

                var targetFiles2025 = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
                {
                    $"Tabela_Docente_{year}.csv",
                    $"Tabela_Escola_{year}.csv",
                    $"Tabela_Matricula_{year}.csv"
                };


                using ZipArchive archive = ZipFile.OpenRead(files[0]);

                foreach (ZipArchiveEntry entry in archive.Entries)
                {
                    if (year <= 2024)
                    {

                        if (entry.FullName.EndsWith($"ed_basica_{year}.csv", StringComparison.OrdinalIgnoreCase))
                        {
                            string finalPath = Path.Combine(ingestionFolder, "..", "done", $"microdados_{year}.csv");
                            entry.ExtractToFile(finalPath, overwrite: true);
                            extracted = true;
                            break;
                        }
                    }
                    else
                    {
                        if (targetFiles2025.Contains(entry.Name))
                        {
                            string finalPath = Path.Combine(ingestionFolder, "..", "done", entry.Name);
                            entry.ExtractToFile(finalPath, overwrite: true);
                            extracted = true;
                            Console.WriteLine($"Arquivo extraído: {entry.Name}");
                        }
                    }
                }

                if (extracted)
                {
                    Console.WriteLine($"Arquivo extraído do ano {year}");
                    File.Delete(zipPath);
                }
                else
                {
                    Console.WriteLine($"Arquivo csv do ano {year} não encontrado dentro do zip.");
                }


                return;

            }
            Thread.Sleep(1000);
        }

        throw new TimeoutException("Tempo esgotado para encontrar o arquivo baixado.");

    }

    public static void ProcessCurrentCensus(IWebDriver driver, WebDriverWait wait, int year, string ingestionFolder)
    {
        int i = 2026 - year;

        IJavaScriptExecutor js = (IJavaScriptExecutor)driver;

        var btn = wait.Until(
            d => d.FindElement(By.XPath($"//*[@id='parent-fieldname-text']/ul[{i}]/li/a"))
        );

        js.ExecuteScript("arguments[0].click();", btn);

        WaitAndReadCsv(ingestionFolder, year);
    }

    public static void ProcessLegacyCensus(IWebDriver driver, WebDriverWait wait, int year, string ingestionFolder)
    {
        int i = 2021 - year;

        IJavaScriptExecutor js = (IJavaScriptExecutor)driver;

        var btn = wait.Until(
            d => d.FindElement(By.XPath($"//*[@id='parent-fieldname-text']/div/ul[{i}]/li/a"))
        );

        // //*[@id="parent-fieldname-text"]/div/ul[4]/li/a 2017
        // //*[@id="parent-fieldname-text"]/div/ul[3]/li/a 2018
        //*[@id="parent-fieldname-text"]/div/ul[2]/li/a  2019
        //*[@id="parent-fieldname-text"]/div/ul[1]/li/a 2020
        //*[@id="parent-fieldname-text"]/ul[5]/li/a 2021
        //*[@id="parent-fieldname-text"]/ul[4]/li/a 2022


        js.ExecuteScript("arguments[0].click();", btn);

        WaitAndReadCsv(ingestionFolder, year);
    }

    public static void RunScraper(IWebDriver driver, WebDriverWait wait, string ingestionFolder)
    {


        foreach (var year in years)
        {
            driver.Navigate().GoToUrl("https://www.gov.br/inep/pt-br/acesso-a-informacao/dados-abertos/microdados/censo-escolar");
            if (year <= 2020)
            {

                ProcessLegacyCensus(driver, wait, year, ingestionFolder);
            }
            else
            {
                ProcessCurrentCensus(driver, wait, year, ingestionFolder);
            }
        }
    }
}