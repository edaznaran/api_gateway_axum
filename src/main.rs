use axum::{
    Extension, Json, Router,
    http::{StatusCode, header::DATE},
    response::IntoResponse,
    routing::{get, post},
};
use chrono::Local;
use futures::StreamExt;
use lapin::{BasicProperties, Connection, ConnectionProperties, options::*, types::FieldTable};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc};
use std::{env, time::Duration};
use tokio::sync::{Mutex, oneshot};
use tracing::{error, info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};
use uuid::Uuid;

// Estructura para el estado compartido de la aplicación
#[derive(Clone)]
struct AppState {
    // Canal de RabbitMQ para publicar
    amqp_channel: Arc<lapin::Channel>,
    // Nombre de la cola de respuesta única para esta instancia
    reply_queue_name: Arc<String>,
    // Mapa para rastrear las peticiones pendientes
    pending_replies: Arc<Mutex<HashMap<String, oneshot::Sender<Vec<u8>>>>>,
}

// Tarea en segundo plano que escucha TODAS las respuestas
async fn response_listener_task(
    channel: Arc<lapin::Channel>,
    reply_queue_name: Arc<String>,
    pending_replies: Arc<Mutex<HashMap<String, oneshot::Sender<Vec<u8>>>>>,
) {
    let mut consumer = channel
        .basic_consume(
            &reply_queue_name,
            "",
            BasicConsumeOptions {
                no_ack: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();

    info!("Response listener started on queue: {}", reply_queue_name);

    // Bucle para procesar las respuestas que llegan
    while let Some(Ok(delivery)) = consumer.next().await {
        if let Some(correlation_id) = delivery.properties.correlation_id() {
            let correlation_id = correlation_id.to_string();

            // Buscar el `Sender` para esta respuesta en el mapa
            if let Some(sender) = pending_replies.lock().await.remove(&correlation_id) {
                // Enviar la data de vuelta al handler que está esperando
                if sender.send(delivery.data).is_err() {
                    warn!(
                        "Failed to send response for correlation_id: {}",
                        correlation_id
                    );
                }
            }
        }
    }
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().expect("Failed to load .env file");
    // Inicializar el logger
    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new(
            env::var("RUST_LOG").unwrap_or_else(|_| "info".into()),
        ))
        .with(tracing_subscriber::fmt::layer())
        .init();

    // connect to RabbitMQ server
    let host = env::var("RABBITMQ_HOST").expect("RABBITMQ_HOST env var not set");
    let user = env::var("RABBITMQ_USER").expect("RABBITMQ_USER env var not set");
    let password = env::var("RABBITMQ_PASSWORD").expect("RABBITMQ_PASSWORD env var not set");
    let vhost = env::var("RABBITMQ_VHOST").expect("RABBITMQ_VHOST env var not set");

    let connection = Connection::connect(
        &format!("amqp://{}:{}@{}:5672/{}", user, password, host, vhost), // rabbitMQ connection string
        ConnectionProperties::default(), // default connection properties
    )
    .await
    .expect("Failed to connect to RabbitMQ");

    // create a communication channel
    /* let channel = connection
    .create_channel()
    .await
    .expect("Failed to create a channel"); */
    let channel = Arc::new(connection.create_channel().await.unwrap());

    /* // declare a queue named "orders"
       channel
           .queue_declare(
               "orders",                       // name of the queue
               QueueDeclareOptions::default(), // default queue options
               Default::default(),             // default additional arguments
           )
           .await
           .expect("Failed to declare the 'orders' queue");

       // Compartimos el canal con el handler de Axum
       let shared_channel = Arc::new(Mutex::new(channel));
    */

    // 1. Crear UNA SOLA cola de respuesta para toda la aplicación
    let reply_queue = channel
        .queue_declare(
            "", // Nombre vacío para que RabbitMQ genere uno
            QueueDeclareOptions {
                exclusive: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();
    let reply_queue_name = Arc::new(reply_queue.name().to_string());

    // 2. Preparar el estado compartido
    let pending_replies = Arc::new(Mutex::new(HashMap::new()));

    // 3. Lanzar la tarea que escucha en la cola de respuesta
    tokio::spawn(response_listener_task(
        channel.clone(),
        reply_queue_name.clone(),
        pending_replies.clone(),
    ));

    let app_state = AppState {
        amqp_channel: channel,
        reply_queue_name,
        pending_replies,
    };
    // build our application with a single route
    let app = Router::new()
        .route("/", get(|| async { "Hello, World!" }))
        .route("/task", post(create_task_handler))
        .route("/countries", get(get_countries_handler))
        .with_state(app_state); // Usamos with_state para inyectar nuestro estado

    // run our app with hyper, listening globally on port 4000
    let listener = tokio::net::TcpListener::bind("0.0.0.0:4000").await.unwrap();
    info!("Axum server listening on http://0.0.0.0:4000");
    axum::serve(listener, app).await.unwrap();
}

// La estructura de la tarea que enviaremos a la cola
#[derive(Serialize, Deserialize, Debug)]
struct Task {
    task_name: String,
    user_id: u32,
}

// El handler que recibe la petición HTTP y publica en RabbitMQ
async fn create_task_handler(
    Extension(amqp_channel): Extension<Arc<Mutex<lapin::Channel>>>,
    Json(payload): Json<Task>,
) -> impl IntoResponse {
    info!("Recibida nueva tarea: {:?}", payload);

    let channel = amqp_channel.lock().await;
    let queue_name = env::var("RABBITMQ_QUEUE").expect("RABBITMQ_QUEUE env var not set");

    // Convertimos nuestro payload a bytes
    let payload_bytes = match serde_json::to_vec(&payload) {
        Ok(bytes) => bytes,
        Err(e) => {
            error!("Error al serializar el payload: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Error interno".to_string(),
            );
        }
    };

    // Publicamos el mensaje en la cola
    match channel
        .basic_publish(
            "",                  // exchange
            queue_name.as_str(), // routing_key (el nombre de la cola)
            BasicPublishOptions::default(),
            &payload_bytes,
            BasicProperties::default().with_delivery_mode(2), // 2 = Persistente
        )
        .await
    {
        Ok(_) => {
            info!("Tarea enviada a la cola '{}'", queue_name);
            (
                StatusCode::ACCEPTED,
                "Tarea aceptada para procesamiento".to_string(),
            )
        }
        Err(e) => {
            error!("Error al enviar tarea a la cola: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "No se pudo encolar la tarea".to_string(),
            )
        }
    }
}

async fn get_countries_handler(
    // Extension(channel): Extension<Arc<Mutex<lapin::Channel>>>,
    axum::extract::State(state): axum::extract::State<AppState>,
) -> impl IntoResponse {
    info!("Fetching countries via RPC, {}", Local::now());
    /* let channel = channel.lock().await;
    let work_queue = env::var("RABBITMQ_QUEUE").expect("RABBITMQ_QUEUE env var not set");
    let correlation_id = Uuid::new_v4().to_string();
    // 1. Crear la cola de respuesta temporal y exclusiva
    let reply_queue = channel
        .queue_declare(
            "", // Nombre vacío para que RabbitMQ genere uno
            QueueDeclareOptions {
                exclusive: true,    // Solo esta conexión puede usarla, se borra al desconectar
                auto_delete: false, // Se borra automáticamente cuando se desconecta
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();

    let reply_to = reply_queue.name().to_string();
    info!("Created temporary reply queue: {}", reply_to);

    // 2. Crear un consumidor para la cola de respuesta
    let mut consumer = channel
        .basic_consume(
            &reply_to,
            "tag",
            BasicConsumeOptions {
                no_ack: true, // No necesitamos ack para esta cola temporal
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();

    // 3. Preparar las propiedades del mensaje
    let props = BasicProperties::default()
        .with_correlation_id(correlation_id.clone().into())
        .with_reply_to(reply_to.into());*/

    let work_queue = env::var("RABBITMQ_QUEUE").expect("RABBITMQ_QUEUE env var not set");
    let correlation_id = Uuid::new_v4().to_string();
    let (tx, rx) = oneshot::channel();

    // Guardar el sender en el mapa para que el listener pueda encontrarlo
    state
        .pending_replies
        .lock()
        .await
        .insert(correlation_id.clone(), tx);

    let props = BasicProperties::default()
        .with_correlation_id(correlation_id.clone().into())
        .with_reply_to(state.reply_queue_name.as_str().into());

    let payload =
        serde_json::json!({"pattern": {"cmd": "findByCriteria"}, "data":{}, "id": correlation_id});
    // 4. Publicar el mensaje en la cola de trabajo
    if let Err(e) = state
        .amqp_channel
        .basic_publish(
            "",
            work_queue.as_str(),
            BasicPublishOptions::default(),
            serde_json::to_vec(&payload).unwrap().as_slice(),
            props,
        )
        .await
    {
        error!("Failed to publish RPC request: {}", e);
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            [("content-type", "text/plain")],
            b"Failed to publish RPC request".to_vec(),
        );
    }
    info!(
        "Published RPC request with correlation_id: {}",
        correlation_id
    );

    // 5. Esperar la respuesta (con un timeout para no esperar indefinidamente)
    match tokio::time::timeout(Duration::from_secs(5), rx).await {
        Ok(Ok(response_data)) => {
            // Comprobar que el correlation_id coincide
            // if let Some(recv_correlation_id) = delivery.properties.correlation_id() {
            //     if recv_correlation_id.as_str() == correlation_id {
            info!("Received matching RPC response, {}", Local::now());
            // Suponemos que delivery.data es Vec<u8> con JSON
            return (
                StatusCode::OK,
                [("content-type", "application/json")],
                response_data,
            );
            //     }
            // }
            // (
            //     StatusCode::INTERNAL_SERVER_ERROR,
            //     [("content-type", "text/plain")],
            //     "Correlation ID mismatch".as_bytes().to_vec(),
            // )
        }
        _ => (
            StatusCode::REQUEST_TIMEOUT,
            [("content-type", "text/plain")],
            "Request timed out or failed".as_bytes().to_vec(),
        ),
    }
}
