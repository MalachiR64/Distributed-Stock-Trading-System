# Distributed Stock Trading System
by Malachi Rosario

## Overview
This project simulates a continuous real-time trading system for a single stock.  
It uses a distributed producer, consumer, worker architecture to model how horizontal scaling can improve a trading pipeline’s ability to keep up with incoming market data.

A producer continuously generates stock events for one ticker. The consumer node acts as the coordinator to receive the continuous stock stream and distribute the info across the worker nodes. The results are then sent back to the consumer, which makes the buy/sell/hold decisions based on a rolling 20-price average.


<img src="system-architecture.png" width="50%">

### Here is the [demo](https://youtu.be/q8WqPaGBZ2U)

## Table of Contents

- [Project Structure](#project-structure)
- [Instructions](#instructions)
- [Scalability](#scalability)
- [Limitations](#limitations)
- [Future Plan](#future-plan)

## Project Structure

```text
├── fabric-project-setup.ipynb      # FABRIC/Jupyter setup and deployment notebook
├── stockcreationscreen.py       # ipywidgets UI for controlling the demo
├── producer.c                   # Generates the stock event stream
├── consumer.c                   # Central coordinator / consumer node
├── consumer.h                   
├── trade_logic.c                # Rolling 20-price average and signal logic
├── worker.c                     # Worker node logic
```

## Instructions
### 1. Set up the nodes
#### a) Open 451-project-setup.ipynb
Create and configure:
- 1 producer node
- 1 consumer node
- 5 worker nodes
#### b) Download the dependencies 
```text
producer_1.execute("sudo apt update -y -qq")
producer_1.execute("sudo apt install -y build-essential net-tools python3-scapy")
producer_1.execute("sudo apt install -y gcc g++ valgrind binutils ")
```
#### c) Make sure the following files are uploaded to the proper nodes:

- `producer.c` on the producer node
- `consumer.c,` `consumer.h`,`trade_logic.c` on the consumer node
- `worker.c` on each worker node

### 2. Launch the widget controller

#### a) Run `stockcreationscreen.py` on the associated notebook cell to create ipywidgets interface.

The UI lets you configure:
- stock ticker
- starting price
- starting trade amount
- number of active worker nodes
### 3. Start the system

When the `Start Trading` is pressed, the notebook:

- compiles `consumer.c` and `trade_logic.c` on the consumer node
- compiles `producer.c` on the producer node
- compiles `worker.c` on each worker node
    - starts the consumer first
    - starts all worker nodes
    - starts the producer last

**code**:
```text
consumer_1.execute('cd ~ && gcc -Wall -Wextra -pthread -o consumer consumer.c trade_logic.c')
            producer_1.execute('cd ~ && gcc -Wall -Wextra -o producer producer.c')

            for worker in workers:
                worker.execute('cd ~ && gcc -Wall -Wextra -o worker worker.c')
            

            
        def start_consumer():
            consumer_1.execute(
                f'cd ~ && '
                f'PORT={port} '
                f'WORKER_PORT={worker_port} '
                f'STARTING_TRADE_AMOUNT={demo_state["starting_trade_amount"]} '
                f'NUM_WORKERS={demo_state["current_worker_nodes"]} '
                f'nohup ./consumer > consumer.log 2>&1 &'
            )

        def start_producer():
            producer_1.execute(
                f'cd ~ && '
                f'CONSUMER_IP={consumer_ip} '
                f'PORT={port} '
                f'SYMBOL={demo_state["ticker"]} '
                f'START_PRICE={demo_state["price"]} '
                f'nohup ./producer > producer.log 2>&1 &'
            )
            
        def start_one_worker(worker_node, idx):
            worker_node.execute(
                f'cd ~ && '
                f'CONSUMER_IP={consumer_ip} '
                f'WORKER_PORT={worker_port} '
                f'nohup ./worker > worker_{idx + 1}.log 2>&1 &'
            )
        
        consumer_thread = threading.Thread(target=start_consumer)
        consumer_thread.start()
        time.sleep(1)
        
        for i, worker_node in enumerate(workers):
            t = threading.Thread(target=start_one_worker, args=(worker_node, i))
            t.start()
            time.sleep(1)
            
        producer_thread = threading.Thread(target=start_producer)
        producer_thread.start()
```
### 4. Observe the trades on the consumer node's `consumer.log`

The system will generate logs that include worker connections, dispatched events, queue drops, trade decisions, and updated trade amounts after sales.

**Example decision output**:
```text
Decision: SELL | event_id=339 current=108.54 avg20=109.41 new_trade_amount=2036.14 dropped=977 Dispatched event 340 to worker 0
```


## Scalability
The purpose of this project is to show that increasing worker nodes improves the system’s ability. When you start the trading system, you can choose between 1-5 worker nodes. As you increase the number of nodes, the system's ability to keep up with the high-rate stock data stream improves. This means more events can be processed in parallel, reducing queue buildup and allowing the rolling 20-price window to be updated more quickly. Also, this results in fewer updates getting dropped once the queue is filled. So by increasing the number of worker nodes, the system is able to process events faster, reduce dropped events, and maintain a more accurate and timely view of recent market activity.

## Limitations

Although this project accomplishes a distributed real-time trading pipeline, several limitations remain. Right now, the data is simulated rather than a live exchange. This means the project has a realistic system architecture but not market behavior. This also extends to the trading strategy. Right now, the implementation is a simple rolling 20-price average strategy. Because of that, instead of the worker nodes making serious computation, they parse the message and sleep for a certain time. Also, the system does not dynamically scale the size of the queue and the number of nodes.

## Future Plan

Any future improvements can be categorized into two types. Improving the current implementation and changes to the system architecture itself. For the current implementation, improvements would include more detailed performance metrics such as event processing latency, throughput, and queue depth, rather than simply events dropped. Also, more realistic market data and a complicated trading strategy would be great improvements. As for changes to the system architecture itself, being able to dynamically scale would improve the system in event handling as well as resource allocation. 