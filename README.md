# Python

# MINT: Monitory and Infrastructure to Console

Este repositório contém o script de monitoramento **MINT**, desenvolvido para capturar métricas de hardware (CPU, RAM, Disco) e o endereço MAC da máquina, exportando os dados em tempo real para um arquivo CSV. 

Este guia explica passo a passo como configurar o ambiente e rodar o projeto em uma instância **AWS EC2** (Ubuntu).


## ☁️ Pré-requisitos
- Uma instância EC2 rodando **Ubuntu** na AWS.
- Acesso à instância via SSH (usando sua chave `.pem`).
---

## 🛠️ Passo a Passo de Configuração na EC2

### 1. Acessar a Instância EC2
Abra o seu terminal no seu computador e conecte-se à sua instância EC2 usando o comando SSH:
```bash
ssh -i "sua-chave.pem" ubuntu@seu-ip-ou-dns-da-ec2.compute-1.amazonaws.com
```

### 2. Atualizar o Sistema e Instalar Pacotes Base
Logo após logar na máquina virtual, atualize os pacotes de segurança do Ubuntu e instale o gerenciador de pacotes do Python (`pip`) e o módulo de ambientes virtuais (`venv`):
```bash
sudo apt update
sudo apt install python3-pip python3-venv -y
```

### 3. Criar e Ativar o Ambiente Virtual
O Ubuntu moderno exige o uso de ambientes virtuais para instalar bibliotecas de terceiros de forma segura. Crie e ative um para o seu projeto:
```bash
python3 -m venv ambiente_mint
source ambiente_mint/bin/activate
```
*(Você saberá que deu certo quando aparecer `(ambiente_mint)` no início da linha do seu terminal).*

### 4. Criar o Arquivo do Código
Crie o arquivo Python diretamente no terminal da EC2 usando o editor de texto `nano`:
```bash
nano captura.py
```
- Cole o código-fonte do script `captura.py` dentro do editor.
- Lembre-se da correção: `mem_ram_total = psutil.virtual_memory().total`.
- Para salvar e sair: pressione `CTRL + X`, depois digite `Y` (para confirmar) e aperte `ENTER`.

### 5. Instalar as Dependências do Projeto
Com o ambiente virtual ativado e o arquivo criado, instale as bibliotecas necessárias para o script funcionar (`psutil` e `getmac`):
```bash
pip install psutil getmac
```

### 6. Executar o Script
Tudo pronto! Para iniciar a captura de dados para a apresentação, rode:
```bash
python captura.py
```

### 7. Verificar os Arquivos Gerados
O script criará o arquivo `dados-captura.csv` no mesmo diretório. Para visualizar se os dados estão sendo inseridos corretamente pelo terminal, use:
```bash
cat dados-captura.csv

FINALIZAR O AMBIENTE VENV: deactivate
```

**OBS: PARA QUALQUER OUTRA UTILIZAÇÃO DE BIBLIOTECA AFINS, SEGUE O MESMO CONCEITO.

