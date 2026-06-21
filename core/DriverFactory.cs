using OpenQA.Selenium;
using OpenQA.Selenium.Chrome;

namespace big_data_spark.core;
public static class DriverFactory
{
    public static IWebDriver CreateDriver(string downloadPath)
    {

        var options = new ChromeOptions();

        options.AddUserProfilePreference("download.default_directory", downloadPath);
        options.AddUserProfilePreference("download.prompt_for_download", false);
        options.AddUserProfilePreference("disable-popup-blocking", "true");
        options.AddUserProfilePreference("safebrowsing.enabled", "true");

        options.AddArgument("--headless=new"); // Roda sem interface gráfica
        options.AddArgument("--disable-gpu");
        options.AddArgument("--no-sandbox");
        options.AddArgument("--disable-dev-shm-usage");

        IWebDriver driver = new ChromeDriver(options);

        return driver;
    }
}