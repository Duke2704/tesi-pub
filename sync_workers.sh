# Sincronizza Worker A (192.168.17.53)
rsync -avz --exclude='logs/*' /home/fdelduca/tesi/sumo-distributed-engine/ fdelduca@192.168.17.53:/home/fdelduca/tesi/sumo-distributed-engine/

# Sincronizza Worker B (192.168.17.55)
rsync -avz --exclude='logs/*' /home/fdelduca/tesi/sumo-distributed-engine/ fdelduca@192.168.17.55:/home/fdelduca/tesi/sumo-distributed-engine/