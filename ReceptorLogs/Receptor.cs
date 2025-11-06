using RabbitMQ.Client.Events;
using RabbitMQ.Client;
using System.Text;

namespace ReceptorLogs
{
    internal class Receptor
    {
        static async Task Main(string[] args)
        {
            var factory = new ConnectionFactory() { HostName = "localhost" };
            using var connection = await factory.CreateConnectionAsync();
            using var channel = await connection.CreateChannelAsync();

            await channel.ExchangeDeclareAsync("logs", ExchangeType.Fanout);

            QueueDeclareOk queueDeclareResult = await channel.QueueDeclareAsync();
            string queueName = queueDeclareResult.QueueName;
            await channel.QueueBindAsync(queueName, "logs", routingKey: String.Empty);

            Console.WriteLine(" [*] Waiting for messages...");

            var consumer = new AsyncEventingBasicConsumer(channel);

            consumer.ReceivedAsync += async Task (model, ea) =>
            {
                var body = ea.Body.ToArray();
                var mensaje = Encoding.UTF8.GetString(body);

                Console.WriteLine(" [x] Received {0}", mensaje);
                int dots = mensaje.Split('.').Length - 1;
                await Task.Delay(dots * 1000);
                Console.WriteLine(" [x] Done");

                await channel.BasicAckAsync(ea.DeliveryTag, false);
            };

            await channel.BasicConsumeAsync(queueName, false, consumer);
            Console.WriteLine("Press [enter] to exit...");
            Console.ReadLine();
        }
    }
}
