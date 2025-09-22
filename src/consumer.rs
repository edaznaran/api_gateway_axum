use futures::StreamExt;
use lapin::{BasicProperties, Connection, ConnectionProperties, options::*, types::FieldTable};
use tracing::{error, info};

pub async fn run_rpc_consumer() {
    let addr = "amqp://guest:guest@localhost:5672/%2f";
    let conn = Connection::connect(addr, ConnectionProperties::default())
        .await
        .expect("Failed to connect to RabbitMQ");

    let channel = conn
        .create_channel()
        .await
        .expect("Failed to create channel");
    let queue_name = "rpc_queue";

    channel
        .queue_declare(
            queue_name,
            QueueDeclareOptions::default(),
            FieldTable::default(),
        )
        .await
        .expect("Failed to declare queue");

    let mut consumer = channel
        .basic_consume(
            queue_name,
            "rpc_server",
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await
        .expect("Failed to create consumer");

    info!("RPC Consumer is waiting for messages.");

    while let Some(delivery) = consumer.next().await {
        let delivery = delivery.expect("Error in delivery");

        // Extraer las propiedades para saber a dónde responder
        let reply_to = delivery.properties.reply_to().clone().unwrap().to_string();
        let correlation_id = delivery
            .properties
            .correlation_id()
            .clone()
            .unwrap()
            .to_string();

        let payload_str = std::str::from_utf8(&delivery.data).unwrap();
        info!(
            "Received RPC request with correlation_id {}: {}",
            correlation_id, payload_str
        );

        // --- Lógica de negocio ---
        // Aquí procesas el payload y generas una respuesta.
        let response_payload = format!("Response to '{}'", payload_str);
        // -------------------------

        // Publicar la respuesta a la cola `reply_to`
        channel
            .basic_publish(
                "",        // default exchange
                &reply_to, // routing_key es el nombre de la cola de respuesta
                BasicPublishOptions::default(),
                response_payload.as_bytes(),
                BasicProperties::default().with_correlation_id(correlation_id.into()),
            )
            .await
            .expect("Failed to publish response");

        // Confirmar el mensaje original
        delivery
            .ack(BasicAckOptions::default())
            .await
            .expect("Failed to ack");
    }
}
