using RabbitMQ.Client;
using System.Text;

namespace EmisorLogs
{
    internal class Emisor
    {
        static async Task Main(string[] args)
        {
            var factory = new ConnectionFactory() { HostName = "localhost" };
            using var connection = await factory.CreateConnectionAsync();
            using var channel = await connection.CreateChannelAsync();

            await channel.ExchangeDeclareAsync("logs", ExchangeType.Fanout);

            Console.WriteLine(" [*] Waiting for messages...");
            while (true)
            {
                var mensaje = GetMessage();
                if (mensaje == "exit")
                {
                    break;
                }

                byte[] body = Encoding.UTF8.GetBytes(mensaje);

                await channel.BasicPublishAsync("logs", String.Empty, body);
                Console.WriteLine(" [x] Sent {0}", mensaje);
            }

            static string GetMessage()
            {
                Console.Write("Please input a message: ");
                string mensaje = Console.ReadLine();
                return (mensaje.Length > 0) ? string.Join(" ", mensaje) : "Hello world!";
            }
        }
    }
}
