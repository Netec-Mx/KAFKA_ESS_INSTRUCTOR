#:package Confluent.Kafka@2.16.0
#:property PublishAot=false
using System.Reflection;
using System.Runtime.InteropServices;
using System.Text;
using Confluent.Kafka;

// rd_kafka_conf(rk) devuelve la configuración ya resuelta del cliente en marcha.
[DllImport("librdkafka")] static extern IntPtr rd_kafka_conf(IntPtr rk);
[DllImport("librdkafka")] static extern int rd_kafka_conf_get(IntPtr conf, string nombre, byte[] destino, ref UIntPtr largo);
// acks es una propiedad de topic. Se lee de la configuración por defecto de los topics del cliente.
[DllImport("librdkafka")] static extern IntPtr rd_kafka_default_topic_conf_dup(IntPtr rk);
[DllImport("librdkafka")] static extern int rd_kafka_topic_conf_get(IntPtr conf, string nombre, byte[] destino, ref UIntPtr largo);

Mostrar("Sin fijar acks ni enable.idempotence", new ProducerConfig { BootstrapServers = "127.0.0.1:32100" });
Mostrar("Con acks 1 y sin fijar enable.idempotence", new ProducerConfig { BootstrapServers = "127.0.0.1:32100", Acks = Acks.Leader });
Mostrar("Con enable.idempotence true y sin fijar acks", new ProducerConfig { BootstrapServers = "127.0.0.1:32100", EnableIdempotence = true });

static void Mostrar(string caso, ProducerConfig config)
{
    using var productor = new ProducerBuilder<string, string>(config).Build();
    var interno = productor.Handle.GetType().GetProperty("LibrdkafkaHandle", BindingFlags.NonPublic | BindingFlags.Instance)!;
    var rk = ((SafeHandle)interno.GetValue(productor.Handle)!).DangerousGetHandle();

    Console.WriteLine($"{caso}. librdkafka {Library.VersionString}");
    var destino = new byte[256];
    var largo = (UIntPtr)destino.Length;
    Escribir("enable.idempotence", rd_kafka_conf_get(rd_kafka_conf(rk), "enable.idempotence", destino, ref largo), destino, largo);
    largo = (UIntPtr)destino.Length;
    Escribir("acks", rd_kafka_topic_conf_get(rd_kafka_default_topic_conf_dup(rk), "acks", destino, ref largo), destino, largo);
}

static void Escribir(string nombre, int resultado, byte[] destino, UIntPtr largo) =>
    Console.WriteLine($"  {nombre} = {(resultado == 0 ? Encoding.UTF8.GetString(destino, 0, (int)largo - 1) : $"no disponible ({resultado})")}");
