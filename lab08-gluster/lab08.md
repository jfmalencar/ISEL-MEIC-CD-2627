# Instalação do GlusterFS em 3 VMs no GCP

Guia para criar o volume GlusterFS usado na fase 4 do TP2: um volume `tp2vol`, do tipo `replica 3`, com um *brick* em cada uma de 3 VMs Ubuntu 24.04, montado em `/data` em todas elas.

Se já tiver as 3 VMs do guia do Spread ([`spread-gcp-3vm.md`](../guiao-lab-spread/spread-gcp-3vm.md)), use essas mesmas VMs: na fase 4, cada VM tem todos os papéis (agendador com Spread, workers e brick do Gluster).

---

## 1. Convenções usadas neste guia

| Variável | Exemplo | Onde se usa |
|---|---|---|
| VMs | `tp2-vm1`, `tp2-vm2`, `tp2-vm3` | nomes no GCP, também usados como nomes dos servidores Gluster |
| Volume | `tp2vol` | nome do volume Gluster |
| Brick | `/bricks/tp2vol` | diretoria do brick, igual nas 3 VMs |
| Ponto de montagem | `/data` | onde o volume é montado em cada VM |

Substitua pelos seus valores.

---

## 2. Criar as VMs

Na consola web do GCP, em **Compute Engine → VM instances → Create instance**, crie as 3 VMs (`tp2-vm1`, `tp2-vm2`, `tp2-vm3`) na mesma região/zona, com:
- **Machine type:** `e2-medium` (4 GB). Na fase 4, cada VM corre também o agendador e os workers, e a VM 1 corre ainda o RabbitMQ.
- **Boot disk:** Ubuntu 24.04 LTS (x86/64), 20 GB.
- **Networking → Network tags:** `tp2`.

Depois de criar a primeira, pode usar **Create similar** para as outras duas. Para abrir um terminal numa VM, use o botão **SSH** na lista de VMs.

As VMs do mesmo projeto resolvem os nomes umas das outras através do DNS interno do GCP. Confirme numa delas:

```bash
ping -c 1 tp2-vm2
```

---

## 3. Regras de firewall

O Gluster usa:
- **TCP 24007–24008** para o daemon de gestão (`glusterd`);
- **TCP 49152 e seguintes** para os processos dos bricks (um porto por brick).

Como as VMs estão na rede `default`, a regra `default-allow-internal` já autoriza todo o tráfego entre elas.

---

## 4. Instalar o Gluster

Nas **três VMs**:

```bash
sudo apt update
sudo apt install -y glusterfs-server
sudo systemctl enable --now glusterd
systemctl status glusterd          # deve estar "active (running)"
```

E criar a diretoria do brick:

```bash
sudo mkdir -p /bricks/tp2vol
```

---

## 5. Formar o *trusted storage pool*

**Só na `tp2-vm1`**, junte as outras duas VMs ao pool:

```bash
sudo gluster peer probe tp2-vm2
sudo gluster peer probe tp2-vm3

# deve apresentar "peer probe: success"
```


Verificar (em qualquer VM):

```bash
sudo gluster peer status           # 2 peers, "State: Peer in Cluster (Connected)"
sudo gluster pool list             # 3 nós
```

---

## 6. Criar e iniciar o volume

**Só na `tp2-vm1`**:

```bash
sudo gluster volume create tp2vol replica 3 \
  tp2-vm1:/bricks/tp2vol \
  tp2-vm2:/bricks/tp2vol \
  tp2-vm3:/bricks/tp2vol \
  force

sudo gluster volume start tp2vol
```

O `force` é necessário porque os bricks estão no disco de sistema da VM, o que o Gluster desaconselha por omissão. Num sistema real, cada brick ficaria num disco próprio mas para o TP2 basta o disco de sistema.

Verificar:

```bash
sudo gluster volume info tp2vol     # Type: Replicate, Number of Bricks: 1 x 3 = 3
sudo gluster volume status tp2vol   # os 3 bricks com "Online: Y"
```

---

## 7. Montar o volume em `/data`

Nas **três VMs**:

```bash
sudo mkdir -p /data
sudo mount -t glusterfs localhost:/tp2vol /data
df -h /data                         # deve mostrar localhost:/tp2vol
```

Cada VM monta o volume através do seu próprio `glusterd` (`localhost`). Para a montagem ser refeita quando a VM reinicia, acrescente uma linha ao `/etc/fstab`:

```bash
echo 'localhost:/tp2vol /data glusterfs defaults,_netdev,x-systemd.requires=glusterd.service 0 0' | sudo tee -a /etc/fstab
```

> As leituras e escritas são **sempre** feitas através de `/data`** e não diretamente em `/bricks/tp2vol`. Se for escrito no brick o volume fica corrompido.

---

## 8. Copiar os dados do TP2

Os dados só precisam de ser copiados **uma vez, para uma das VMs**: ficam imediatamente visíveis nas outras.

Envio o ficheiro `data.zip` para a VM `tp2-vm1`:

```bash
sudo apt install -y unzip
sudo chmod 777 /data                # a raiz do volume pertence ao root
unzip ~/data.zip -d /data
chmod -R a+rwX /data/results        # os workers nas 3 VMs escrevem aqui (permissão de escrita para qualquer utilizador)
```

---

## 9. Testar a replicação

1. Na `tp2-vm1`, crie um ficheiro: `echo ola > /data/teste.txt`
2. Na `tp2-vm2` e na `tp2-vm3`, leia-o: `cat /data/teste.txt`
3. Em cada VM, confirme que existe uma cópia no brick local, **apenas para consulta**: `ls -l /bricks/tp2vol/teste.txt`
4. Confirme que os contentores das tarefas veem o volume:
   ```bash
   docker run --rm -v /data:/data tp2-tasks:1.0 checksum --input input/documents --output results/teste
   ls /data/results/teste
   ```
   (requer o Docker e a imagem `tp2-tasks:1.0` instalados nessa VM, ver o README da imagem)

---

## 10. Resolução de problemas

| Sintoma | Causa provável | O que fazer |
|---|---|---|
| `peer probe: failed` (a outra VM não responde) | `glusterd` parado na outra VM, ou TCP 24007 bloqueado | `systemctl status glusterd` nessa VM; verificar a firewall (secção 3) |
| `peer probe` falha a resolver o nome | Nome da VM errado ou VM noutro projeto | Confirmar com `ping tp2-vm2`; em alternativa, usar o IP interno |
| `volume create: ... is already part of a volume` | A diretoria do brick foi usada num volume anterior | Usar uma diretoria nova (ex.: `/bricks/tp2vol2`) |
| `volume create: ... root partition` | Falta o `force` | Acrescentar `force` no fim do comando (secção 6) |
| Brick com `Online: N` no `volume status` | Processo do brick parado | `sudo gluster volume start tp2vol force` |
| `Transport endpoint is not connected` ao aceder a `/data` | Montagem perdeu a ligação (ex.: volume parado e reiniciado) | `sudo umount -l /data` e voltar a montar (secção 7) |
| `/data` vazio depois de reiniciar a VM | Volume não foi montado no arranque | `sudo mount -a` e verificar a linha do `/etc/fstab` |
| `Permission denied` ao criar `results/...` | Permissões de `/data` | `sudo chmod -R a+rwX /data/results` (secção 8) |

Comandos úteis:

```bash
sudo gluster peer status
sudo gluster volume info tp2vol
sudo gluster volume status tp2vol
sudo gluster volume heal tp2vol info
```

---
