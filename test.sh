#!/bin/bash

echo "🚚🌐 Teste da Blockchain de Entregas Descentralizada 🌐🚚"
echo "======================================================="
echo ""
echo "Este script testa a funcionalidade P2P da blockchain"
echo "Execute múltiplos nós antes de rodar este teste:"
echo ""
echo "Terminal 1: cargo run 3030 8000"
echo "Terminal 2: cargo run 3031 8001" 
echo "Terminal 3: cargo run 3032 8002"
echo ""
echo "Aguarde todos os nós iniciarem, então execute este script"
echo ""
read -p "Pressione ENTER para continuar..."

echo ""
echo "=== CONFIGURANDO REDE P2P ==="

# Conectar nó 1 ao nó 2
echo "🔗 Conectando nó 1 (port 3030) ao nó 2 (port 8001)..."
curl -s -X POST http://localhost:3030/api/peers \
  -H "Content-Type: application/json" \
  -d '{"peer_address": "127.0.0.1:8001"}' | jq '.'

echo ""

# Conectar nó 1 ao nó 3
echo "🔗 Conectando nó 1 (port 3030) ao nó 3 (port 8002)..."
curl -s -X POST http://localhost:3030/api/peers \
  -H "Content-Type: application/json" \
  -d '{"peer_address": "127.0.0.1:8002"}' | jq '.'

echo ""

# Conectar nó 2 ao nó 3
echo "🔗 Conectando nó 2 (port 3031) ao nó 3 (port 8002)..."
curl -s -X POST http://localhost:3031/api/peers \
  -H "Content-Type: application/json" \
  -d '{"peer_address": "127.0.0.1:8002"}' | jq '.'

echo ""
echo "⏱️  Aguardando sincronização da rede..."
sleep 3

echo ""
echo "=== VERIFICANDO STATUS DA REDE ==="

echo "📊 Status do Nó 1:"
curl -s -X GET http://localhost:3030/api/network | jq '.'

echo ""
echo "📊 Status do Nó 2:"
curl -s -X GET http://localhost:3031/api/network | jq '.'

echo ""
echo "📊 Status do Nó 3:"
curl -s -X GET http://localhost:3032/api/network | jq '.'

echo ""
echo "=== TESTANDO PROPAGAÇÃO DE ENTREGAS ==="

# Criar entrega no nó 1
echo "📦 Criando entrega no Nó 1..."
curl -s -X POST http://localhost:3030/api/deliveries \
  -H "Content-Type: application/json" \
  -d '{
    "tracking_id": "P2P_TEST_001",
    "sender": "Amazon Nó 1",
    "recipient": "Cliente P2P",
    "origin": "São Paulo, SP",
    "destination": "Rio de Janeiro, RJ", 
    "carrier": "Correios P2P",
    "estimated_delivery": 1640995200
  }' | jq '.'

echo ""
echo "⏱️  Aguardando propagação..."
sleep 2

# Verificar se a entrega apareceu nos outros nós
echo "🔍 Verificando se a entrega apareceu no Nó 2..."
curl -s -X GET http://localhost:3031/api/deliveries/P2P_TEST_001 | jq '.'

echo ""
echo "🔍 Verificando se a entrega apareceu no Nó 3..."
curl -s -X GET http://localhost:3032/api/deliveries/P2P_TEST_001 | jq '.'

echo ""
echo "=== TESTANDO ATUALIZAÇÃO DE STATUS ==="

# Atualizar status no nó 2
echo "📝 Atualizando status no Nó 2..."
curl -s -X PUT http://localhost:3031/api/deliveries/P2P_TEST_001 \
  -H "Content-Type: application/json" \
  -d '{
    "status": "PickedUp",
    "location": "Centro de Distribuição RJ",
    "carrier": "Correios P2P",
    "notes": "Pacote coletado via rede P2P",
    "updated_by": "funcionario_no2"
  }' | jq '.'

echo ""
echo "⏱️  Aguardando propagação da atualização..."
sleep 2

# Verificar histórico nos outros nós
echo "📜 Histórico no Nó 1:"
curl -s -X GET http://localhost:3030/api/deliveries/P2P_TEST_001/history | jq '.'

echo ""
echo "📜 Histórico no Nó 3:"
curl -s -X GET http://localhost:3032/api/deliveries/P2P_TEST_001/history | jq '.'

echo ""
echo "=== TESTANDO MINERAÇÃO DISTRIBUÍDA ==="

# Adicionar mais eventos
echo "📝 Adicionando evento no Nó 3..."
curl -s -X PUT http://localhost:3032/api/deliveries/P2P_TEST_001 \
  -H "Content-Type: application/json" \
  -d '{
    "status": "InTransit",
    "location": "Rodovia BR-116, KM 300",
    "carrier": "Correios P2P",
    "notes": "Em trânsito via rede P2P",
    "updated_by": "motorista_no3"
  }' | jq '.'

echo ""

# Minerar no nó 1
echo "⛏️  Minerando bloco no Nó 1..."
curl -s -X POST http://localhost:3030/api/mine | jq '.'

echo ""
echo "⏱️  Aguardando propagação do bloco..."
sleep 3

echo ""
echo "=== VERIFICANDO SINCRONIZAÇÃO FINAL ==="

echo "⛓️  Tamanho da chain no Nó 1:"
curl -s -X GET http://localhost:3030/api/network | jq '.data.chain_length'

echo "⛓️  Tamanho da chain no Nó 2:"
curl -s -X GET http://localhost:3031/api/network | jq '.data.chain_length'

echo "⛓️  Tamanho da chain no Nó 3:"
curl -s -X GET http://localhost:3032/api/network | jq '.data.chain_length'

echo ""
echo "=== VALIDAÇÃO DA BLOCKCHAIN ==="

echo "✅ Validando chain no Nó 1:"
curl -s -X GET http://localhost:3030/api/validate | jq '.'

echo ""
echo "✅ Validando chain no Nó 2:"
curl -s -X GET http://localhost:3031/api/validate | jq '.'

echo ""
echo "✅ Validando chain no Nó 3:"
curl -s -X GET http://localhost:3032/api/validate | jq '.'

echo ""
echo "=== TESTE DE CONSENSO ==="

# Criar várias entregas em nós diferentes simultaneamente
echo "🚀 Testando criação simultânea de entregas..."

curl -s -X POST http://localhost:3030/api/deliveries \
  -H "Content-Type: application/json" \
  -d '{"tracking_id": "CONCURRENT_A", "sender": "Sender A", "recipient": "User A", "origin": "SP", "destination": "RJ", "carrier": "Express"}' &

curl -s -X POST http://localhost:3031/api/deliveries \
  -H "Content-Type: application/json" \
  -d '{"tracking_id": "CONCURRENT_B", "sender": "Sender B", "recipient": "User B", "origin": "MG", "destination": "BA", "carrier": "Loggi"}' &

curl -s -X POST http://localhost:3032/api/deliveries \
  -H "Content-Type: application/json" \
  -d '{"tracking_id": "CONCURRENT_C", "sender": "Sender C", "recipient": "User C", "origin": "PR", "destination": "SC", "carrier": "Total"}' &

wait

echo ""
echo "⏱️  Aguardando propagação das entregas simultâneas..."
sleep 3

# Minerar em nós diferentes
echo "⛏️  Mineração simultânea em múltiplos nós..."
curl -s -X POST http://localhost:3030/api/mine &
curl -s -X POST http://localhost:3031/api/mine &
curl -s -X POST http://localhost:3032/api/mine &

wait

echo ""
echo "⏱️  Aguardando consenso..."
sleep 5

echo ""
echo "📊 Status final da rede:"
echo "Nó 1:"
curl -s -X GET http://localhost:3030/api/network | jq '{node_id, chain_length, peers: (.data.peers | length)}'

echo "Nó 2:"
curl -s -X GET http://localhost:3031/api/network | jq '{node_id, chain_length, peers: (.data.peers | length)}'

echo "Nó 3:"
curl -s -X GET http://localhost:3032/api/network | jq '{node_id, chain_length, peers: (.data.peers | length)}'

echo ""
echo "🎉 Teste da rede P2P concluído!"
echo ""
echo "🔍 Para monitorar a rede em tempo real, use:"
echo "watch -n 2 'curl -s http://localhost:3030/api/network | jq .data'"
