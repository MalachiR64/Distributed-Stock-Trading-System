import ipywidgets as widgets
import threading
import time

port = 8080
worker_port = 8081
max_worker_nodes = 5

demo_state = {
    "ticker": "AAPL",
    "price": 100.0,
    "starting_trade_amount": 2000,
    "ending_trade_amount":0,
    "max_worker_nodes": max_worker_nodes,
    "current_worker_nodes": 1
}

def create_stock_widget():
    ticker_widget = widgets.Text(
        value=demo_state["ticker"],
        description="Ticker:"
    )

    price_widget = widgets.FloatText(
        value=demo_state["price"],
        description="Start Price:"
    )

    def update_state(change=None):
        demo_state["ticker"] = ticker_widget.value.upper()
        demo_state["price"] = price_widget.value

    ticker_widget.observe(update_state, names="value")
    price_widget.observe(update_state, names="value")

    update_state()

    ui = widgets.VBox([ticker_widget, price_widget])
    return ui, demo_state

def create_trading_controls(demo_state,producer_1,producer_ip,consumer_1,consumer_ip,workers):
    worker_slider = widgets.IntSlider(
        value=demo_state["current_worker_nodes"],
        min=1,
        max=demo_state["max_worker_nodes"],
        step=1,
        description="Workers:"
    )

    trade_amount_input = widgets.IntText(
        value=demo_state["starting_trade_amount"],
        description="Trade $:"
    )

    start_button = widgets.Button(
        description="Start Trading",
        button_style="success"
    )

    stop_button = widgets.Button(
        description="Stop Trading",
        button_style="danger"
    )

    status_output = widgets.Output()

    def update_state(change=None):
        demo_state["current_worker_nodes"] = worker_slider.value
        demo_state["starting_trade_amount"] = trade_amount_input.value

    worker_slider.observe(update_state, names="value")
    trade_amount_input.observe(update_state, names="value")

    def on_start_clicked(b):
        demo_state["is_trading"] = True
        with status_output:
            status_output.clear_output()
            print(" Trading STARTED")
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

        with status_output:
            print("Files are running")
            print(f"Ticker: {demo_state['ticker']}")
            print(f"Start price: {demo_state['price']}")
            print(f"Selected workers: {demo_state['current_worker_nodes']}")
            print("All worker nodes were started; coordinator will later decide how many to use.")

        
    def on_stop_clicked(b):
        demo_state["is_trading"] = False
        with status_output:
            status_output.clear_output()
            print("Trading STOPPED")
            for worker in workers:
                worker.execute(" rm worker_*.log")
                worker.execute(" rm worker")

            consumer_1.execute("rm consumer ")
            
            producer_1.execute("rm producer ")
            producer_1.execute("rm producer.log ")

            consumer_1.execute("pkill consumer ")

            producer_1.execute("pkill producer")
            print("cleaned up binaries")

    start_button.on_click(on_start_clicked)
    stop_button.on_click(on_stop_clicked)

    update_state()

    ui = widgets.VBox([
        worker_slider,
        trade_amount_input,
        widgets.HBox([start_button, stop_button]),
        status_output
    ])

    return ui