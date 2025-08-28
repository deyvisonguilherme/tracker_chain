use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH, Duration};
use sha2::{Digest, Sha256};
use serde::{Deserialize, Serialize};
use warp::{Filter, Reply};
use tokio::{self, net::{TcpListener, TcpStream}, io::{AsyncReadExt, AsyncWriteExt}, time::sleep};
// use std::net::SocketAddr;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DeliveryStatus {
    Created,
    PickedUp,
    InTransit,
    OutForDelivery,
    Delivered,
    Failed,
    Returned,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeliveryEvent {
    pub tracking_id: String,
    pub status: DeliveryStatus,
    pub location: String,
    pub carrier: String,
    pub notes: String,
    pub timestamp: u64,
    pub updated_by: String,
}

impl DeliveryEvent {
    pub fn new(
        tracking_id: String,
        status: DeliveryStatus,
        location: String,
        carrier: String,
        notes: String,
        updated_by: String,
    ) -> Self {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("Time went backwards")
            .as_secs();

        DeliveryEvent {
            tracking_id,
            status,
            location,
            carrier,
            notes,
            timestamp,
            updated_by,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeliveryInfo {
    pub tracking_id: String,
    pub sender: String,
    pub recipient: String,
    pub origin: String,
    pub destination: String,
    pub current_status: DeliveryStatus,
    pub current_location: String,
    pub created_at: u64,
    pub estimated_delivery: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Block {
    pub index: u64,
    pub timestamp: u64,
    pub delivery_events: Vec<DeliveryEvent>,
    pub previous_hash: String,
    pub nonce: u64,
    pub hash: String,
    pub miner: String,
}

impl Block {
    pub fn new(index: u64, delivery_events: Vec<DeliveryEvent>, previous_hash: String, miner: String) -> Self {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("Time went backwards")
            .as_secs();

        let mut block = Block {
            index,
            timestamp,
            delivery_events,
            previous_hash,
            nonce: 0,
            hash: String::new(),
            miner,
        };

        block.hash = block.calculate_hash();
        block
    }

    pub fn calculate_hash(&self) -> String {
        let data = format!(
            "{}{}{}{}{}{}",
            self.index,
            self.timestamp,
            serde_json::to_string(&self.delivery_events).unwrap_or_default(),
            self.previous_hash,
            self.nonce,
            self.miner
        );

        let mut hasher = Sha256::new();
        hasher.update(data.as_bytes());
        format!("{:x}", hasher.finalize())
    }

    pub fn mine_block(&mut self, difficulty: usize) {
        let target = "0".repeat(difficulty);

        println!("🔨 Minerando bloco {} (dificuldade: {})...", self.index, difficulty);
        let start_time = SystemTime::now();

        while &self.hash[..difficulty] != target {
            self.nonce += 1;
            self.hash = self.calculate_hash();
        }

        let mining_time = SystemTime::now()
            .duration_since(start_time)
            .unwrap()
            .as_millis();

        println!(
            "✅ Bloco {} minerado por {} em {}ms! Hash: {}",
            self.index, self.miner, mining_time, &self.hash[..20]
        );
    }
}

// Mensagens P2P
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum P2PMessage {
    RequestChain,
    SendChain(Vec<Block>),
    NewBlock(Block),
    NewEvent(DeliveryEvent),
    RequestPeers,
    SendPeers(Vec<String>),
    Ping,
    Pong,
}

#[derive(Debug, Clone)]
pub struct P2PNode {
    pub id: String,
    pub address: String,
    pub port: u16,
    pub peers: Arc<Mutex<HashSet<String>>>,
}

impl P2PNode {
    pub fn new(address: String, port: u16) -> Self {
        let id = format!("node_{}_{}", address, port);
        P2PNode {
            id,
            address,
            port,
            peers: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    pub fn get_address(&self) -> String {
        format!("{}:{}", self.address, self.port)
    }

    pub async fn connect_to_peer(&self, peer_address: &str) -> Result<TcpStream, Box<dyn std::error::Error + Send + Sync>> {
        println!("🔗 Conectando ao peer: {}", peer_address);
        let stream = TcpStream::connect(peer_address).await?;

        // Adicionar peer à lista
        {
            let mut peers = self.peers.lock().unwrap();
            peers.insert(peer_address.to_string());
        }

        println!("✅ Conectado ao peer: {}", peer_address);
        Ok(stream)
    }

    pub async fn broadcast_message(&self, message: P2PMessage) {
        let peers = {
            let peers_guard = self.peers.lock().unwrap();
            peers_guard.clone()
        };

        for peer in peers {
            if let Ok(mut stream) = self.connect_to_peer(&peer).await {
                let message_json = serde_json::to_string(&message).unwrap_or_default();
                let _ = stream.write_all(message_json.as_bytes()).await;
            }
        }
    }

    pub fn add_peer(&self, peer_address: String) {
        let mut peers = self.peers.lock().unwrap();
        peers.insert(peer_address);
    }

    pub fn get_peers(&self) -> Vec<String> {
        let peers = self.peers.lock().unwrap();
        peers.iter().cloned().collect()
    }
}

#[derive(Debug)]
pub struct DeliveryBlockchain {
    pub chain: Vec<Block>,
    pub difficulty: usize,
    pub pending_events: Vec<DeliveryEvent>,
    pub deliveries: HashMap<String, DeliveryInfo>,
    pub node: P2PNode,
    pub is_mining: bool,
}

impl DeliveryBlockchain {
    pub fn clone_inner(&self) -> Self {
        Self {
            node: self.node.clone(),
            chain: self.chain.clone(),
            pending_events: self.pending_events.clone(),
            deliveries: self.deliveries.clone(),
            difficulty: self.difficulty,
            is_mining: self.is_mining,
        }
    }

    pub fn new(node_address: String, node_port: u16) -> Self {
        let node = P2PNode::new(node_address, node_port);

        let mut blockchain = DeliveryBlockchain {
            chain: Vec::new(),
            difficulty: 2,
            pending_events: Vec::new(),
            deliveries: HashMap::new(),
            node,
            is_mining: false,
        };

        blockchain.create_genesis_block();
        blockchain
    }

    fn create_genesis_block(&mut self) {
        let genesis_events = vec![
            DeliveryEvent::new(
                "GENESIS-001".to_string(),
                DeliveryStatus::Created,
                "Sistema".to_string(),
                "DeliveryChain".to_string(),
                "Bloco gênesis da rede de entregas descentralizada".to_string(),
                "system".to_string(),
            )
        ];

        let mut genesis_block = Block::new(0, genesis_events, "0".to_string(), self.node.id.clone());
        genesis_block.mine_block(self.difficulty);

        self.chain.push(genesis_block);
        self.update_deliveries_from_chain();
    }

    pub fn get_latest_block(&self) -> &Block {
        self.chain.last().expect("Blockchain deve ter pelo menos o bloco gênesis")
    }

    pub fn create_delivery(&mut self,
                           tracking_id: String,
                           sender: String,
                           recipient: String,
                           origin: String,
                           destination: String,
                           carrier: String,
                           estimated_delivery: Option<u64>,
    ) -> Result<(), String> {
        if self.deliveries.contains_key(&tracking_id) {
            return Err("ID de rastreamento já existe".to_string());
        }

        let delivery_info = DeliveryInfo {
            tracking_id: tracking_id.clone(),
            sender,
            recipient,
            origin: origin.clone(),
            destination,
            current_status: DeliveryStatus::Created,
            current_location: origin.clone(),
            created_at: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("Time went backwards")
                .as_secs(),
            estimated_delivery,
        };

        let event = DeliveryEvent::new(
            tracking_id.clone(),
            DeliveryStatus::Created,
            origin,
            carrier,
            "Entrega criada".to_string(),
            "system".to_string(),
        );

        self.deliveries.insert(tracking_id, delivery_info);
        self.pending_events.push(event.clone());

        // Broadcast do evento para a rede
        tokio::spawn({
            let node = self.node.clone();
            let event = event.clone();
            async move {
                node.broadcast_message(P2PMessage::NewEvent(event)).await;
            }
        });

        Ok(())
    }

    pub fn update_delivery_status(&mut self,
                                  tracking_id: String,
                                  new_status: DeliveryStatus,
                                  location: String,
                                  carrier: String,
                                  notes: String,
                                  updated_by: String,
    ) -> Result<(), String> {
        if !self.deliveries.contains_key(&tracking_id) {
            return Err("ID de rastreamento não encontrado".to_string());
        }

        let event = DeliveryEvent::new(
            tracking_id.clone(),
            new_status.clone(),
            location.clone(),
            carrier,
            notes,
            updated_by,
        );

        // Atualizar informações da entrega
        if let Some(delivery) = self.deliveries.get_mut(&tracking_id) {
            delivery.current_status = new_status;
            delivery.current_location = location;
        }

        self.pending_events.push(event.clone());

        // Broadcast do evento para a rede
        tokio::spawn({
            let node = self.node.clone();
            let event = event.clone();
            async move {
                node.broadcast_message(P2PMessage::NewEvent(event)).await;
            }
        });

        Ok(())
    }

    pub fn mine_pending_events(&mut self) {
        if self.pending_events.is_empty() {
            println!("⚠️  Nenhum evento pendente para minerar");
            return;
        }

        if self.is_mining {
            println!("⚠️  Mineração já em andamento");
            return;
        }

        self.is_mining = true;

        let mut block = Block::new(
            self.chain.len() as u64,
            self.pending_events.clone(),
            self.get_latest_block().hash.clone(),
            self.node.id.clone(),
        );

        block.mine_block(self.difficulty);

        // Adicionar bloco à chain
        self.chain.push(block.clone());
        self.pending_events.clear();
        self.update_deliveries_from_chain();

        // Broadcast do novo bloco para a rede
        tokio::spawn({
            let node = self.node.clone();
            let block = block.clone();
            async move {
                node.broadcast_message(P2PMessage::NewBlock(block)).await;
            }
        });

        self.is_mining = false;
    }

    pub fn add_block(&mut self, block: Block) -> Result<(), String> {
        // Validar o bloco antes de adicionar
        if !self.is_valid_block(&block) {
            return Err("Bloco inválido".to_string());
        }

        // Verificar se já temos este bloco
        if self.chain.iter().any(|b| b.hash == block.hash) {
            return Err("Bloco já existe".to_string());
        }

        // Verificar se o bloco é sequencial
        let expected_index = self.chain.len() as u64;
        if block.index != expected_index {
            return Err(format!("Índice do bloco incorreto. Esperado: {}, Recebido: {}", expected_index, block.index));
        }

        // Adicionar bloco e atualizar estado
        self.chain.push(block);
        self.update_deliveries_from_chain();

        println!("✅ Novo bloco adicionado à chain: #{}", self.chain.len() - 1);
        Ok(())
    }

    pub fn replace_chain(&mut self, new_chain: Vec<Block>) -> Result<(), String> {
        if new_chain.len() <= self.chain.len() {
            return Err("Nova chain não é maior que a atual".to_string());
        }

        if !self.is_chain_valid_external(&new_chain) {
            return Err("Nova chain é inválida".to_string());
        }

        println!("🔄 Substituindo chain local por uma mais longa ({} -> {} blocos)", self.chain.len(), new_chain.len());
        self.chain = new_chain;
        self.update_deliveries_from_chain();
        Ok(())
    }

    fn is_valid_block(&self, block: &Block) -> bool {
        // Verificar hash
        if block.hash != block.calculate_hash() {
            return false;
        }

        // Verificar proof of work
        let target = "0".repeat(self.difficulty);
        if &block.hash[..self.difficulty] != target {
            return false;
        }

        // Verificar hash do bloco anterior
        if block.index > 0 {
            let previous_block = &self.chain[(block.index - 1) as usize];
            if block.previous_hash != previous_block.hash {
                return false;
            }
        }

        true
    }

    fn is_chain_valid_external(&self, chain: &Vec<Block>) -> bool {
        for i in 1..chain.len() {
            let current_block = &chain[i];
            let previous_block = &chain[i - 1];

            if current_block.hash != current_block.calculate_hash() {
                return false;
            }

            if current_block.previous_hash != previous_block.hash {
                return false;
            }

            let target = "0".repeat(self.difficulty);
            if &current_block.hash[..self.difficulty] != target {
                return false;
            }
        }
        true
    }

    pub fn handle_p2p_message(&mut self, message: P2PMessage) -> Option<P2PMessage> {
        match message {
            P2PMessage::RequestChain => {
                Some(P2PMessage::SendChain(self.chain.clone()))
            }
            P2PMessage::SendChain(chain) => {
                if let Err(e) = self.replace_chain(chain) {
                    println!("❌ Erro ao processar nova chain: {}", e);
                }
                None
            }
            P2PMessage::NewBlock(block) => {
                if let Err(e) = self.add_block(block) {
                    println!("❌ Erro ao adicionar novo bloco: {}", e);
                }
                None
            }
            P2PMessage::NewEvent(event) => {
                // Adicionar evento aos pendentes se não for duplicado
                if !self.pending_events.iter().any(|e| {
                    e.tracking_id == event.tracking_id &&
                        e.timestamp == event.timestamp &&
                        std::mem::discriminant(&e.status) == std::mem::discriminant(&event.status)
                }) {
                    self.pending_events.push(event);
                    println!("📨 Novo evento recebido da rede");
                }
                None
            }
            P2PMessage::RequestPeers => {
                Some(P2PMessage::SendPeers(self.node.get_peers()))
            }
            P2PMessage::SendPeers(peers) => {
                for peer in peers {
                    self.node.add_peer(peer);
                }
                None
            }
            P2PMessage::Ping => Some(P2PMessage::Pong),
            P2PMessage::Pong => {
                println!("🏓 Pong recebido");
                None
            }
        }
    }

    pub async fn sync_with_network(&mut self) {
        println!("🔄 Sincronizando com a rede...");
        self.node.broadcast_message(P2PMessage::RequestChain).await;
        self.node.broadcast_message(P2PMessage::RequestPeers).await;
    }

    fn update_deliveries_from_chain(&mut self) {
        // Reconstruir entregas a partir da blockchain
        let mut new_deliveries = HashMap::new();

        for block in &self.chain {
            for event in &block.delivery_events {
                let delivery = new_deliveries.entry(event.tracking_id.clone())
                    .or_insert_with(|| {
                        // Criar entrega básica se não existir
                        DeliveryInfo {
                            tracking_id: event.tracking_id.clone(),
                            sender: "Unknown".to_string(),
                            recipient: "Unknown".to_string(),
                            origin: event.location.clone(),
                            destination: "Unknown".to_string(),
                            current_status: event.status.clone(),
                            current_location: event.location.clone(),
                            created_at: event.timestamp,
                            estimated_delivery: None,
                        }
                    });

                // Atualizar com o evento mais recente
                if event.timestamp >= delivery.created_at {
                    delivery.current_status = event.status.clone();
                    delivery.current_location = event.location.clone();
                }
            }
        }

        // Manter informações detalhadas das entregas existentes
        for (tracking_id, new_delivery) in new_deliveries {
            if let Some(existing) = self.deliveries.get(&tracking_id) {
                self.deliveries.insert(tracking_id, DeliveryInfo {
                    sender: existing.sender.clone(),
                    recipient: existing.recipient.clone(),
                    destination: existing.destination.clone(),
                    estimated_delivery: existing.estimated_delivery,
                    ..new_delivery
                });
            } else {
                self.deliveries.insert(tracking_id, new_delivery);
            }
        }
    }

    pub fn get_delivery_history(&self, tracking_id: &str) -> Vec<&DeliveryEvent> {
        let mut events = Vec::new();

        for block in &self.chain {
            for event in &block.delivery_events {
                if event.tracking_id == tracking_id {
                    events.push(event);
                }
            }
        }

        events.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));
        events
    }

    pub fn get_delivery_info(&self, tracking_id: &str) -> Option<&DeliveryInfo> {
        self.deliveries.get(tracking_id)
    }

    pub fn get_all_deliveries(&self) -> Vec<&DeliveryInfo> {
        self.deliveries.values().collect()
    }

    pub fn is_chain_valid(&self) -> bool {
        self.is_chain_valid_external(&self.chain)
    }

    pub fn get_network_info(&self) -> NetworkInfo {
        NetworkInfo {
            node_id: self.node.id.clone(),
            node_address: self.node.get_address(),
            peers: self.node.get_peers(),
            chain_length: self.chain.len(),
            pending_events: self.pending_events.len(),
            is_mining: self.is_mining,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct NetworkInfo {
    pub node_id: String,
    pub node_address: String,
    pub peers: Vec<String>,
    pub chain_length: usize,
    pub pending_events: usize,
    pub is_mining: bool,
}

// Servidor P2P
pub async fn start_p2p_server(
    blockchain: Arc<Mutex<DeliveryBlockchain>>,
    port: u16,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listener = TcpListener::bind(format!("0.0.0.0:{}", port)).await?;
    println!("🌐 Servidor P2P iniciado na porta {}", port);

    loop {
        let (mut socket, addr) = listener.accept().await?;
        let blockchain = blockchain.clone();

        tokio::spawn(async move {
            let mut buffer = [0; 4096];

            match socket.read(&mut buffer).await {
                Ok(n) => {
                    let message_str = String::from_utf8_lossy(&buffer[..n]);

                    if let Ok(message) = serde_json::from_str::<P2PMessage>(&message_str) {
                        println!("📨 Mensagem P2P recebida de {}: {:?}", addr, message);

                        let response = {
                            let mut bc = blockchain.lock().unwrap();
                            bc.handle_p2p_message(message)
                        };

                        if let Some(response_msg) = response {
                            let response_json = serde_json::to_string(&response_msg).unwrap_or_default();
                            let _ = socket.write_all(response_json.as_bytes()).await;
                        }
                    }
                }
                Err(e) => println!("❌ Erro ao ler mensagem P2P: {}", e),
            }
        });
    }
}

const NETWORK_SYNC_INTERVAL_SECS: u64 = 30;

pub async fn start_network_sync(blockchain: Arc<Mutex<DeliveryBlockchain>>) {
    let mut interval = tokio::time::interval(Duration::from_secs(NETWORK_SYNC_INTERVAL_SECS));

    loop {
        interval.tick().await;
        spawn_sync_task(&blockchain).await;
    }
}

async fn spawn_sync_task(blockchain: &Arc<Mutex<DeliveryBlockchain>>) {
    let blockchain_clone = {
        let blockchain_guard = blockchain.lock().unwrap();
        blockchain_guard.clone_inner()
    };

    tokio::spawn(async move {
        let mut blockchain_instance = blockchain_clone;
        blockchain_instance.sync_with_network().await;
    });
}

// Estruturas para API REST
#[derive(Debug, Deserialize)]
struct CreateDeliveryRequest {
    tracking_id: String,
    sender: String,
    recipient: String,
    origin: String,
    destination: String,
    carrier: String,
    estimated_delivery: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct UpdateDeliveryRequest {
    status: DeliveryStatus,
    location: String,
    carrier: String,
    notes: String,
    updated_by: String,
}

#[derive(Debug, Deserialize)]
struct ConnectPeerRequest {
    peer_address: String,
}

#[derive(Debug, Serialize)]
struct ApiResponse<T> {
    success: bool,
    message: String,
    data: Option<T>,
}

type BlockchainState = Arc<Mutex<DeliveryBlockchain>>;

// Handlers da API REST
async fn create_delivery(
    blockchain: BlockchainState,
    request: CreateDeliveryRequest,
) -> Result<impl Reply, warp::Rejection> {
    let mut bc = blockchain.lock().unwrap();

    match bc.create_delivery(
        request.tracking_id.clone(),
        request.sender,
        request.recipient,
        request.origin,
        request.destination,
        request.carrier,
        request.estimated_delivery,
    ) {
        Ok(_) => {
            let response = ApiResponse {
                success: true,
                message: "Entrega criada e propagada na rede".to_string(),
                data: Some(request.tracking_id),
            };
            Ok(warp::reply::json(&response))
        }
        Err(e) => {
            let response = ApiResponse::<String> {
                success: false,
                message: e,
                data: None,
            };
            Ok(warp::reply::json(&response))
        }
    }
}

async fn update_delivery(
    tracking_id: String,
    blockchain: BlockchainState,
    request: UpdateDeliveryRequest,
) -> Result<impl Reply, warp::Rejection> {
    let mut bc = blockchain.lock().unwrap();

    match bc.update_delivery_status(
        tracking_id.clone(),
        request.status,
        request.location,
        request.carrier,
        request.notes,
        request.updated_by,
    ) {
        Ok(_) => {
            let response = ApiResponse {
                success: true,
                message: "Status atualizado e propagado na rede".to_string(),
                data: Some(tracking_id),
            };
            Ok(warp::reply::json(&response))
        }
        Err(e) => {
            let response = ApiResponse::<String> {
                success: false,
                message: e,
                data: None,
            };
            Ok(warp::reply::json(&response))
        }
    }
}

async fn get_delivery(
    tracking_id: String,
    blockchain: BlockchainState,
) -> Result<impl Reply, warp::Rejection> {
    let bc = blockchain.lock().unwrap();

    match bc.get_delivery_info(&tracking_id) {
        Some(delivery) => {
            let response = ApiResponse {
                success: true,
                message: "Entrega encontrada".to_string(),
                data: Some(delivery),
            };
            Ok(warp::reply::json(&response))
        }
        None => {
            let response = ApiResponse::<DeliveryInfo> {
                success: false,
                message: "Entrega não encontrada".to_string(),
                data: None,
            };
            Ok(warp::reply::json(&response))
        }
    }
}

async fn get_delivery_history(
    tracking_id: String,
    blockchain: BlockchainState,
) -> Result<impl Reply, warp::Rejection> {
    let bc = blockchain.lock().unwrap();
    let history = bc.get_delivery_history(&tracking_id);

    let response = ApiResponse {
        success: true,
        message: format!("Histórico de {} eventos", history.len()),
        data: Some(history),
    };

    Ok(warp::reply::json(&response))
}

async fn get_all_deliveries(
    blockchain: BlockchainState,
) -> Result<impl Reply, warp::Rejection> {
    let bc = blockchain.lock().unwrap();
    let deliveries = bc.get_all_deliveries();

    let response = ApiResponse {
        success: true,
        message: format!("Total de {} entregas", deliveries.len()),
        data: Some(deliveries),
    };

    Ok(warp::reply::json(&response))
}

async fn mine_block(
    blockchain: BlockchainState,
) -> Result<impl Reply, warp::Rejection> {
    let mut bc = blockchain.lock().unwrap();
    bc.mine_pending_events();

    let response = ApiResponse {
        success: true,
        message: "Bloco minerado e propagado na rede".to_string(),
        data: Some(bc.chain.len()),
    };

    Ok(warp::reply::json(&response))
}

async fn validate_chain(
    blockchain: BlockchainState,
) -> Result<impl Reply, warp::Rejection> {
    let bc = blockchain.lock().unwrap();
    let is_valid = bc.is_chain_valid();

    let response = ApiResponse {
        success: is_valid,
        message: if is_valid { "Blockchain válida" } else { "Blockchain inválida" }.to_string(),
        data: Some(is_valid),
    };

    Ok(warp::reply::json(&response))
}

async fn get_network_info(
    blockchain: BlockchainState,
) -> Result<impl Reply, warp::Rejection> {
    let bc = blockchain.lock().unwrap();
    let network_info = bc.get_network_info();

    let response = ApiResponse {
        success: true,
        message: "Informações da rede".to_string(),
        data: Some(network_info),
    };

    Ok(warp::reply::json(&response))
}

async fn connect_peer(
    blockchain: BlockchainState,
    request: ConnectPeerRequest,
) -> Result<impl Reply, warp::Rejection> {
    let bc = blockchain.lock().unwrap();
    bc.node.add_peer(request.peer_address.clone());

    // Tentar conectar e sincronizar
    tokio::spawn({
        let node = bc.node.clone();
        let peer_addr = request.peer_address.clone();
        async move {
            if let Ok(_) = node.connect_to_peer(&peer_addr).await {
                node.broadcast_message(P2PMessage::RequestChain).await;
                node.broadcast_message(P2PMessage::RequestPeers).await;
            }
        }
    });

    let response = ApiResponse {
        success: true,
        message: "Peer adicionado e sincronização iniciada".to_string(),
        data: Some(request.peer_address),
    };

    Ok(warp::reply::json(&response))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Parâmetros do nó
    let args: Vec<String> = std::env::args().collect();
    let api_port = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(3030);
    let p2p_port = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(8000);

    println!("🚚🌐 Blockchain de Entregas Descentralizada 🌐🚚");
    println!("==============================================");
    println!("📊 API Port: {}", api_port);
    println!("🔗 P2P Port: {}", p2p_port);

    // Inicializar blockchain com nó P2P
    let blockchain = Arc::new(Mutex::new(DeliveryBlockchain::new(
        "127.0.0.1".to_string(),
        p2p_port,
    )));

    // Adicionar dados de exemplo
    {
        let mut bc = blockchain.lock().unwrap();

        // Criar algumas entregas de exemplo
        bc.create_delivery(
            "BR123456789".to_string(),
            "Loja ABC".to_string(),
            "João Silva".to_string(),
            "São Paulo, SP".to_string(),
            "Rio de Janeiro, RJ".to_string(),
            "Correios".to_string(),
            Some(1640995200),
        ).unwrap();

        bc.create_delivery(
            "BR987654321".to_string(),
            "E-commerce XYZ".to_string(),
            "Maria Santos".to_string(),
            "Belo Horizonte, MG".to_string(),
            "Salvador, BA".to_string(),
            "Transportadora Express".to_string(),
            None,
        ).unwrap();

        // Adicionar alguns eventos
        bc.update_delivery_status(
            "BR123456789".to_string(),
            DeliveryStatus::PickedUp,
            "Centro de Distribuição SP".to_string(),
            "Correios".to_string(),
            "Pacote coletado".to_string(),
            "funcionario01".to_string(),
        ).unwrap();

        // Minerar bloco inicial
        bc.mine_pending_events();
    }

    // Iniciar servidor P2P em background
    let blockchain_p2p = blockchain.clone();
    tokio::spawn(async move {
        if let Err(e) = start_p2p_server(blockchain_p2p, p2p_port).await {
            println!("❌ Erro no servidor P2P: {}", e);
        }
    });

    // Iniciar sincronização automática da rede
    let blockchain_sync = blockchain.clone();
    tokio::spawn(async move {
        start_network_sync(blockchain_sync).await;
    });

    // Aguardar um pouco para inicializar serviços
    sleep(Duration::from_millis(1000)).await;

    // Configurar rotas da API REST
    let cors = warp::cors()
        .allow_any_origin()
        .allow_headers(vec!["content-type"])
        .allow_methods(vec!["GET", "POST", "PUT"]);

    let blockchain_filter = warp::any().map(move || blockchain.clone());

    // POST /api/deliveries - Criar nova entrega
    let create_delivery = warp::path!("api" / "deliveries")
        .and(warp::post())
        .and(blockchain_filter.clone())
        .and(warp::body::json())
        .and_then(create_delivery);

    // PUT /api/deliveries/:id - Atualizar status da entrega
    let update_delivery = warp::path!("api" / "deliveries" / String)
        .and(warp::put())
        .and(blockchain_filter.clone())
        .and(warp::body::json())
        .and_then(update_delivery);

    // GET /api/deliveries/:id - Obter informações da entrega
    let get_delivery = warp::path!("api" / "deliveries" / String)
        .and(warp::get())
        .and(blockchain_filter.clone())
        .and_then(get_delivery);

    // GET /api/deliveries/:id/history - Obter histórico completo
    let get_history = warp::path!("api" / "deliveries" / String / "history")
        .and(warp::get())
        .and(blockchain_filter.clone())
        .and_then(get_delivery_history);

    // GET /api/deliveries - Listar todas as entregas
    let get_all = warp::path!("api" / "deliveries")
        .and(warp::get())
        .and(blockchain_filter.clone())
        .and_then(get_all_deliveries);

    // POST /api/mine - Minerar bloco
    let mine = warp::path!("api" / "mine")
        .and(warp::post())
        .and(blockchain_filter.clone())
        .and_then(mine_block);

    // GET /api/validate - Validar blockchain
    let validate = warp::path!("api" / "validate")
        .and(warp::get())
        .and(blockchain_filter.clone())
        .and_then(validate_chain);

    // GET /api/network - Informações da rede
    let network_info = warp::path!("api" / "network")
        .and(warp::get())
        .and(blockchain_filter.clone())
        .and_then(get_network_info);

    // POST /api/peers - Conectar a um peer
    let connect_peer_route = warp::path!("api" / "peers")
        .and(warp::post())
        .and(blockchain_filter.clone())
        .and(warp::body::json())
        .and_then(connect_peer);

    let routes = create_delivery
        .or(update_delivery)
        .or(get_delivery)
        .or(get_history)
        .or(get_all)
        .or(mine)
        .or(validate)
        .or(network_info)
        .or(connect_peer_route)
        .with(cors);

    println!("\n🌐 Servidor API iniciado em http://localhost:{}", api_port);
    println!("🔗 Servidor P2P iniciado em tcp://localhost:{}", p2p_port);
    println!("\n📋 Endpoints da API REST:");
    println!("POST   /api/deliveries              - Criar entrega");
    println!("PUT    /api/deliveries/:id          - Atualizar status");
    println!("GET    /api/deliveries/:id          - Obter entrega");
    println!("GET    /api/deliveries/:id/history  - Histórico completo");
    println!("GET    /api/deliveries              - Listar todas");
    println!("POST   /api/mine                    - Minerar bloco");
    println!("GET    /api/validate                - Validar chain");
    println!("GET    /api/network                 - Info da rede");
    println!("POST   /api/peers                   - Conectar peer");

    println!("\n🚀 Como executar múltiplos nós:");
    println!("Nó 1: cargo run 3030 8000");
    println!("Nó 2: cargo run 3031 8001");
    println!("Nó 3: cargo run 3032 8002");

    println!("\n🔗 Conectar nós:");
    println!("curl -X POST http://localhost:3030/api/peers -H \"Content-Type: application/json\" -d '{{\"peer_address\": \"127.0.0.1:8001\"}}'");

    // Iniciar servidor API REST
    warp::serve(routes)
        .run(([127, 0, 0, 1], api_port))
        .await;

    Ok(())
}