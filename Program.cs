using big_data_spark.Scrapers;
using big_data_spark.core;
using OpenQA.Selenium.Support.UI;

namespace big_data_spark;
public class Program
{
    public static void Main(string[] args)
    {
        Console.WriteLine("Iniciando o processo de ingestão...");

        var rootDir = Directory.GetCurrentDirectory();
        Console.WriteLine($"Root directory: {rootDir}");
        
        var ingestionFolder = Path.Combine(rootDir, "data", "ingestion");
        var downloadsFolder = Path.Combine(rootDir, "data", "done");

        if(Directory.Exists(ingestionFolder) && Directory.Exists(downloadsFolder)) 
        {
            Directory.Delete(ingestionFolder, true);
            Directory.Delete(downloadsFolder, true);

            Directory.CreateDirectory(ingestionFolder);
            Directory.CreateDirectory(downloadsFolder);
            
        }

        using var driver = DriverFactory.CreateDriver(ingestionFolder);
        WebDriverWait wait = new(driver, TimeSpan.FromSeconds(30));

        InepScraper.RunScraper(driver, wait, ingestionFolder);

        Console.WriteLine("Processo de ingestão finalizado.");
    }
}