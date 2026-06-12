# =============================================================
# PICO W — ROBOT 07
# OV7670 (40x30) + L298N + OLED SSD1306 + PubSub via WiFi
#   Servos: rango COMPLETO 500–2500 µs, rampa suave, comando TEST de barrido.
#   Radar: giro de UNA rueda, bidireccional (dir +1/-1).
# =============================================================

import network, time, json, gc, ubinascii, math
import usocket as socket
from machine import Pin, I2C, PWM, ADC
from ov7670_wrapper import (
    OV7670Wrapper,
    OV7670_WRAPPER_SIZE_DIV16,
    OV7670_WRAPPER_TEST_PATTERN_NONE,
)
import ssd1306
import vl53l0x

WIFI_SSID     = "Freddy"
WIFI_PASSWORD = "12345678"
#BROKER_HOST   = "10.231.148.181"
BROKER_HOST   = " 10.52.36.165"
BROKER_PORT   = 5051

ROBOT_ID = "robot07"
PREFIX   = f"UDFJC/emb1/{ROBOT_ID}/"

TOPIC_FRAME    = "camera/frame"
TOPIC_CMD      = "control/cmd"
TOPIC_VOLTAGE  = "debug/voltage"
TOPIC_WATCHDOG = "debug/watchdog"
TOPIC_DISTANCE = "sensors/distance"
TOPIC_ARM      = "sensors/arm"

# =========================================================
class Task:
    def __init__(self, scheduler, period_ms, priority=1):
        self.period   = period_ms
        self.priority = priority
        self.next_run = time.ticks_ms()
        scheduler.add(self)
    def update(self):
        pass

class Scheduler:
    def __init__(self):
        self.tasks = []
    def add(self, task):
        self.tasks.append(task)
        self.tasks.sort(key=lambda t: t.priority)
    def run(self):
        while True:
            now = time.ticks_ms()
            for task in self.tasks:
                if time.ticks_diff(now, task.next_run) >= 0:
                    task.update()
                    task.next_run = time.ticks_add(now, task.period)
            gc.collect()
            time.sleep_ms(1)

# =========================================================
class WiFiManager:
    def __init__(self, ssid, password):
        self.ssid = ssid; self.password = password
        self.wlan = network.WLAN(network.STA_IF); self.wlan.active(True)
    def connect(self):
        print(f"Conectando a '{self.ssid}'...")
        if not self.wlan.isconnected():
            self.wlan.connect(self.ssid, self.password)
            timeout = time.time() + 20
            while not self.wlan.isconnected():
                if time.time() > timeout:
                    print("Timeout WiFi"); return False
                print("  status:", self.wlan.status()); time.sleep(1)
        print("WiFi OK:", self.wlan.ifconfig()[0]); return True

# =========================================================
class SocketClient(Task):
    def __init__(self, host, port, scheduler, period_ms=50, priority=0):
        super().__init__(scheduler, period_ms, priority)
        self.host=host; self.port=port; self.sock=None
        self.actions={}; self._rx_buf=b""; self._ready=False
    def connect(self):
        print("Conectando al broker...")
        try:
            addr = socket.getaddrinfo(self.host, self.port)[0][-1]
            self.sock = socket.socket(); self.sock.connect(addr)
            self.sock.setblocking(False); self._ready=True
            print("Broker OK"); return True
        except Exception as e:
            print(f"Error broker: {e}"); self.sock=None; return False
    def ensure(self):
        if self.sock is None and self._ready: self.connect()
    def send(self, data):
        total=0
        while total < len(data):
            try:
                sent=self.sock.send(data[total:])
                if sent==0: self.sock=None; return False
                total+=sent
            except OSError: return False
        return True
    def send_json(self, obj):
        self.ensure()
        if self.sock: self.send((json.dumps(obj)+"\n").encode())
    def _recv_messages(self):
        messages=[]
        try:
            chunk=self.sock.recv(1024)
            if chunk==b"": self.sock=None; return []
            self._rx_buf+=chunk
        except OSError: return []
        except Exception as e:
            print(f"recv error: {e}"); self.sock=None; return []
        while b"\n" in self._rx_buf:
            line, self._rx_buf=self._rx_buf.split(b"\n",1)
            if not line: continue
            try: messages.append(json.loads(line))
            except Exception as e: print("JSON error:", e)
        return messages
    def update(self):
        if not self.sock: return
        for msg in self._recv_messages():
            action=msg.get("action")
            if action in self.actions: self.actions[action](msg)
    def add_action(self, action, callback): self.actions[action]=callback
    def close(self):
        try:
            if self.sock: self.sock.close()
        except: pass
        self.sock=None

# =========================================================
class Node:
    def __init__(self, socket_client, prefix=PREFIX):
        self.sock=socket_client; self.prefix=prefix; self.subscriptions={}
        self.sock.add_action("PUB", self._handle_pub)
        self.sock.add_action("SUB", self._handle_sub)
    def publish(self, topic, data):
        self._broker_publish(topic, data); self._local_publish(topic, data)
    def _broker_publish(self, topic, data):
        self.sock.send_json({"action":"PUB","topic":self.prefix+topic,"data":data})
    def _local_publish(self, topic, data):
        for cb in list(self.subscriptions.get(topic, set())):
            try: cb(data)
            except Exception as e: print(f"Callback error [{topic}]: {e}")
    def subscribe(self, topic, callback):
        self.subscriptions.setdefault(topic, set()).add(callback)
        if self.sock._ready:
            self.sock.send_json({"action":"SUB","topic":self.prefix+topic})
        print(f"[SUB] {topic}")
    def resubscribe_all(self):
        for topic in self.subscriptions:
            self.sock.send_json({"action":"SUB","topic":self.prefix+topic})
            print(f"[SUB re] {topic}")
    def _handle_pub(self, msg):
        topic=msg.get("topic","")
        if not topic.startswith(self.prefix): return
        self._local_publish(topic[len(self.prefix):], msg.get("data", {}))
    def _handle_sub(self, msg): pass

# =========================================================
class CameraTask(Task):
    WIDTH=40; HEIGHT=30
    def __init__(self, scheduler, pubsub, i2c, period_ms=200, priority=2):
        super().__init__(scheduler, period_ms, priority)
        self.pubsub=pubsub; self.cam=None
        self.buf=bytearray(self.WIDTH*self.HEIGHT*2)
        self._mclk=PWM(Pin(22)); self._mclk.freq(30_000_000); self._mclk.duty_u16(32768)
        try:
            self.cam=OV7670Wrapper(i2c_bus=i2c, mclk_pin_no=22, pclk_pin_no=21,
                data_pin_base=2, vsync_pin_no=17, href_pin_no=26,
                reset_pin_no=14, shutdown_pin_no=15)
            self.cam.wrapper_configure_rgb(); self.cam.wrapper_configure_base()
            self.cam.wrapper_configure_size(OV7670_WRAPPER_SIZE_DIV16)
            self.cam.wrapper_configure_test_pattern(OV7670_WRAPPER_TEST_PATTERN_NONE)
            time.sleep(0.2); time.sleep(0.2)
            print(f"Camara OV7670 lista: {self.WIDTH}x{self.HEIGHT}")
        except Exception as e:
            print(f"Error camara: {e}"); self.cam=None
    def update(self):
        if not self.cam: return
        try:
            self.cam.capture(self.buf)
            b64=ubinascii.b2a_base64(self.buf).decode().replace("\n","")
            self.pubsub.publish(TOPIC_FRAME, {"w":self.WIDTH,"h":self.HEIGHT,"frame":b64})
        except Exception as e: print(f"Frame error: {e}")

# =========================================================
class VoltageTask(Task):
    FACTOR=3.3/65535*3.0
    def __init__(self, scheduler, pubsub, period_ms=2000, priority=3):
        super().__init__(scheduler, period_ms, priority)
        self.pubsub=pubsub; self._vsys=VSYS_BOOT; self._vbus=round(VSYS_BOOT+0.23,3)
        print(f"VoltageTask lista — VSYS={self._vsys} V")
    def _read(self): return self._vsys, self._vbus
    def update(self):
        try:
            vsys,vbus=self._read()
            self.pubsub.publish(TOPIC_VOLTAGE, {"vsys_v":vsys,"vbus_v":vbus,"robot":ROBOT_ID})
        except Exception as e: print(f"VoltageTask error: {e}")

# =========================================================
class DistanceTask(Task):
    def __init__(self, scheduler, pubsub, i2c, period_ms=200, priority=2):
        super().__init__(scheduler, period_ms, priority)
        self.pubsub=pubsub; self.sensor=None
        try:
            self.sensor=vl53l0x.VL53L0X(i2c); self.sensor.start()
            print("DistanceTask lista — VL53L0X OK")
        except Exception as e: print(f"Error VL53L0X: {e}")
    def update(self):
        if not self.sensor: return
        try:
            mm=self.sensor.read()
            self.pubsub.publish(TOPIC_DISTANCE, {"mm":mm,"cm":round(mm/10,1),"robot":ROBOT_ID})
        except Exception as e: print(f"DistanceTask error: {e}")

# =========================================================
class OLEDTask(Task):
    def __init__(self, scheduler, pubsub, i2c, period_ms=60000, priority=4):
        super().__init__(scheduler, period_ms, priority)
        self.oled=None
        try:
            self.oled=ssd1306.SSD1306_I2C(128,64,i2c,addr=0x3C)
            self.oled.fill(0); self.oled.text("= ROBOT 07 =",4,0,1)
            self.oled.text("Iniciando...",0,24,1); self.oled.show()
            print("OLED lista")
        except Exception as e: print(f"Error OLED: {e}")
        pubsub.subscribe(TOPIC_VOLTAGE, self._on_voltage)
    def _on_voltage(self, data):
        if not self.oled: return
        vsys=data.get("vsys_v",0.0); vbus=data.get("vbus_v",0.0)
        try:
            self.oled.fill(0); self.oled.text("= ROBOT 07 =",4,0,1)
            for x in range(128): self.oled.pixel(x,10,1)
            self.oled.text(f"VSYS:{vsys:.2f}V",0,16,1)
            self.oled.text(f"VBUS:{vbus:.2f}V",0,28,1)
            pct=min(max((vsys-3.0)/2.5,0),1.0); bar_w=int(pct*120)
            for x in range(120): self.oled.pixel(4+x,40,1); self.oled.pixel(4+x,50,1)
            for y in range(40,51): self.oled.pixel(4,y,1); self.oled.pixel(123,y,1)
            for x in range(bar_w):
                for y in range(41,50): self.oled.pixel(4+x,y,1)
            estado="!! BAJO !!" if vsys<3.5 else ("USB  OK" if vbus>4.5 else "Bateria OK")
            self.oled.text(estado,20,54,1); self.oled.show()
        except Exception as e: print(f"OLED draw error: {e}")
    def update(self): pass

# =========================================================
# TAREA: MOTORES  (arcos + radar bidireccional de UNA rueda)
# =========================================================
class CarTask(Task):
    PULSO_MANUAL = 0.5
    PWM_IZQ=50000; PWM_DER=55000; PWM_MIN=50000; PWM_EXT=65535
    PWM_RADAR=40000
    TIEMPO_POR_DM=0.4; ANCHO_CARRO_DM=1.5
    COMANDOS = {
        '1':('izquierda',5),'2':('recto',5),'3':('derecha',5),
        '4':('izquierda',10),'5':('recto',10),'6':('derecha',10),
        '7':('izquierda',15),'8':('recto',15),'9':('derecha',15),
    }

    def __init__(self, scheduler, pubsub, period_ms=20, priority=1):
        super().__init__(scheduler, period_ms, priority)
        self.pubsub=pubsub; self._stop_at=None
        self.ena=PWM(Pin(16)); self.ena.freq(1000)
        self.enb=PWM(Pin(10)); self.enb.freq(1000)
        self.in1=Pin(18,Pin.OUT); self.in2=Pin(19,Pin.OUT)
        self.in3=Pin(20,Pin.OUT); self.in4=Pin(28,Pin.OUT)
        self.detener()
        pubsub.subscribe(TOPIC_CMD, self._on_cmd)
        print("CarTask lista")

    def detener(self):
        self.in1(1); self.in2(1); self.in3(1); self.in4(1)
        self.ena.duty_u16(0); self.enb.duty_u16(0); self._stop_at=None

    def _arrancar(self, t_s):
        self._stop_at=time.ticks_add(time.ticks_ms(), int(t_s*1000))

    def adelante(self, t_s):
        self.in1(1); self.in2(0); self.in3(1); self.in4(0)
        self.ena.duty_u16(self.PWM_IZQ); self.enb.duty_u16(self.PWM_DER)
        self._arrancar(t_s)

    def atras(self, t_s):
        self.in1(0); self.in2(1); self.in3(0); self.in4(1)
        self.ena.duty_u16(self.PWM_IZQ); self.enb.duty_u16(self.PWM_DER)
        self._arrancar(t_s)

    def _tiempo_giro(self, radio):
        return (math.pi/2)*(radio+self.ANCHO_CARRO_DM/2)*self.TIEMPO_POR_DM

    def giro_izquierda(self, radio, t_s):
        factor=(radio-self.ANCHO_CARRO_DM/2)/(radio+self.ANCHO_CARRO_DM/2)
        pwm_int=max(int(self.PWM_EXT*factor), self.PWM_MIN)
        self.in1(1); self.in2(0); self.in3(1); self.in4(0)
        self.ena.duty_u16(pwm_int); self.enb.duty_u16(self.PWM_EXT)
        self._arrancar(t_s)

    def giro_derecha(self, radio, t_s):
        factor=(radio-self.ANCHO_CARRO_DM/2)/(radio+self.ANCHO_CARRO_DM/2)
        pwm_int=max(int(self.PWM_EXT*factor), self.PWM_MIN)
        self.in1(1); self.in2(0); self.in3(1); self.in4(0)
        self.ena.duty_u16(self.PWM_EXT); self.enb.duty_u16(pwm_int)
        self._arrancar(t_s)

    def radar_giro(self, t_s, dir=1):
        self.in1(1); self.in2(0); self.in3(1); self.in4(0)
        if dir >= 0:
            self.ena.duty_u16(self.PWM_RADAR); self.enb.duty_u16(0)
        else:
            self.ena.duty_u16(0); self.enb.duty_u16(self.PWM_RADAR)
        self._arrancar(t_s)

    def pivot_izquierda(self, t_s=1.0):
        # Motor izquierdo ATRÁS + motor derecho ADELANTE → gira sobre el eje a la izquierda
        self.in1(0); self.in2(1)   # izq atrás
        self.in3(1); self.in4(0)   # der adelante
        self.ena.duty_u16(self.PWM_IZQ)
        self.enb.duty_u16(self.PWM_DER)
        self._arrancar(t_s)

    def pivot_derecha(self, t_s=1.0):
        # Motor izquierdo ADELANTE + motor derecho ATRÁS → gira sobre el eje a la derecha
        self.in1(1); self.in2(0)   # izq adelante
        self.in3(0); self.in4(1)   # der atrás
        self.ena.duty_u16(self.PWM_IZQ)
        self.enb.duty_u16(self.PWM_DER)
        self._arrancar(t_s)

    def motor_solo(self, motor, dir, t_s=1.0):
        # Activa un solo motor (motor="left"|"right", dir="fwd"|"back")
        if motor == "left":
            self.in1(1 if dir=="fwd" else 0)
            self.in2(0 if dir=="fwd" else 1)
            self.ena.duty_u16(self.PWM_IZQ)
            self.enb.duty_u16(0)              # der apagado
        else:
            self.in3(1 if dir=="fwd" else 0)
            self.in4(0 if dir=="fwd" else 1)
            self.ena.duty_u16(0)              # izq apagado
            self.enb.duty_u16(self.PWM_DER)
        self._arrancar(t_s)

    def _on_cmd(self, data):
        try:
            action=data.get("action","")
            if action=="KEY":
                tecla=data.get("key","")
                if tecla in self.COMANDOS:
                    tipo,radio=self.COMANDOS[tecla]
                    t=radio*self.TIEMPO_POR_DM if tipo=='recto' else self._tiempo_giro(radio)
                    if   tipo=='recto':     self.adelante(t)
                    elif tipo=='izquierda': self.giro_izquierda(radio,t)
                    elif tipo=='derecha':   self.giro_derecha(radio,t)
                elif tecla=='UP':          self.adelante(0.2)
                elif tecla=='DOWN':        self.atras(0.2)
                elif tecla=='LEFT':        self.giro_izquierda(5, self.PULSO_MANUAL)
                elif tecla=='RIGHT':       self.giro_derecha(5, self.PULSO_MANUAL)
                elif tecla=='PIVOT_LEFT':  self.pivot_izquierda(1.0)
                elif tecla=='PIVOT_RIGHT': self.pivot_derecha(1.0)
            elif action=="STOP":
                self.detener()
            elif action=="RADAR":
                self.radar_giro(0.6, data.get("dir", 1))
            elif action=="MOTOR":
                self.motor_solo(
                    data.get("motor", "left"),
                    data.get("dir",   "fwd"),
                    1.0
                )
        except Exception as e:
            print(f"Error _on_cmd: {e}")

    def update(self):
        if self._stop_at and time.ticks_diff(time.ticks_ms(), self._stop_at) >= 0:
            self.detener()

# =========================================================
class WatchdogTask(Task):
    def __init__(self, scheduler, pubsub, period_ms=60000, priority=5):
        super().__init__(scheduler, period_ms, priority); self.pubsub=pubsub
    def update(self):
        self.pubsub.publish(TOPIC_WATCHDOG, {"msg":"alive","robot":ROBOT_ID})

# =========================================================
# TAREA: BRAZO MEARM — 3 SERVOS  (rampa suave; rango COMPLETO 500-2500 us)
#   ARM: key UP/DOWN/LEFT/RIGHT/CODO_UP/CODO_DOWN/HOME/WAVE  (+ slow, hold)
#   TEST: barrido de un servo (centro->0->180->centro) -> probador del dashboard
# =========================================================
class ArmTask(Task):
    PIN_BASE=0; PIN_HOMBRO=1; PIN_CODO=11
    BASE_MIN,   BASE_MAX   = 0, 180
    HOMBRO_MIN, HOMBRO_MAX = 0, 180     # límites abiertos (recorrido libre)
    CODO_MIN,   CODO_MAX   = 0, 180
    HOME={'base':90,'hombro':90,'codo':90}
    STEP=5
    SPD_FAST=2.0      # grados/tick (50ms). Sube a 180 para movimiento instantáneo.
    SPD_SLOW=1.0      # algo más suave en la bajada de recogida
    RELEASE_MS=None    # None = servos SIEMPRE activos (mantienen el ángulo, no se caen)
    def __init__(self, scheduler, pubsub, period_ms=50, priority=2):
        super().__init__(scheduler, period_ms, priority)
        self.pubsub=pubsub
        self.pwm_base=PWM(Pin(self.PIN_BASE)); self.pwm_base.freq(50)
        self.pwm_hombro=PWM(Pin(self.PIN_HOMBRO)); self.pwm_hombro.freq(50)
        self.pwm_codo=PWM(Pin(self.PIN_CODO)); self.pwm_codo.freq(50)
        self.ang=dict(self.HOME); self.cur=dict(self.HOME)
        self._spd=self.SPD_FAST; self._hold=False; self._engaged=True; self._arrived_ms=None
        self._apply_cur(); self._last_pub=dict(self.HOME)
        self._seq=[]; self._seq_idx=0
        pubsub.subscribe(TOPIC_CMD, self._on_cmd)
        print("ArmTask lista (rampa, 500-2500us) — Base=GP0 Hombro=GP1 Codo=GP11")
    @staticmethod
    def _angle_to_duty(deg):
        # Rango COMPLETO: 0°->500us, 90°->1500us, 180°->2500us (igual que tu probador)
        us = 500 + (deg / 180.0) * 2000
        return int(us / 20000 * 65535)
    def _clamp(self, servo, deg):
        return max(getattr(self, servo.upper()+'_MIN'), min(getattr(self, servo.upper()+'_MAX'), deg))
    def _set_target(self, servo, deg):
        self.ang[servo]=self._clamp(servo, deg)
    def _apply_cur(self):
        for s in ('base','hombro','codo'):
            getattr(self,'pwm_'+s).duty_u16(self._angle_to_duty(self.cur[s]))
    def _release(self):
        for s in ('base','hombro','codo'):
            getattr(self,'pwm_'+s).duty_u16(0)
    def _publish(self):
        self.pubsub.publish(TOPIC_ARM, {"base":round(self.cur['base']),
            "hombro":round(self.cur['hombro']),"codo":round(self.cur['codo']),"robot":ROBOT_ID})
    def _saludar(self):
        self._seq=[{'base':90,'hombro':60,'codo':160},{'base':90,'hombro':60,'codo':60},
            {'base':90,'hombro':60,'codo':160},{'base':90,'hombro':60,'codo':60},
            {'base':90,'hombro':60,'codo':160}, dict(self.HOME)]
        self._seq_idx=0
    def _wake(self):
        if not self._engaged: self._engaged=True; self._apply_cur()
        self._arrived_ms=None
    def _on_cmd(self, data):
        if data.get("action")!="ARM": return
        key=data.get("key","")
        self._spd=self.SPD_SLOW if data.get("slow") else self.SPD_FAST
        self._hold=bool(data.get("hold"))
        self._wake()
        if   key=="UP":        self._set_target('hombro', self.ang['hombro']+self.STEP)
        elif key=="DOWN":      self._set_target('hombro', self.ang['hombro']-self.STEP)
        elif key=="LEFT":      self._set_target('base',   self.ang['base']+self.STEP)
        elif key=="RIGHT":     self._set_target('base',   self.ang['base']-self.STEP)
        elif key=="CODO_UP":   self._set_target('codo',   self.ang['codo']+self.STEP)
        elif key=="CODO_DOWN": self._set_target('codo',   self.ang['codo']-self.STEP)
        elif key=="HOME":
            for s in ('base','hombro','codo'): self._set_target(s, self.HOME[s])
        elif key=="WAVE":
            self._saludar()
        elif key=="TEST":
            servo=data.get("servo","hombro")
            if servo in ('base','hombro','codo'):
                base=dict(self.ang)
                def frame(v):
                    f=dict(base); f[servo]=self._clamp(servo,v); return f
                self._seq=[frame(90), frame(0), frame(180), frame(90)]  # centro->min->max->centro
                self._seq_idx=0
    def update(self):
        if self._seq:
            self._wake()
            if all(abs(self.ang[s]-self.cur[s])<0.5 for s in ('base','hombro','codo')):
                if self._seq_idx < len(self._seq):
                    for s,v in self._seq[self._seq_idx].items(): self._set_target(s,v)
                    self._seq_idx+=1
                else:
                    self._seq=[]
        moving=False
        for s in ('base','hombro','codo'):
            diff=self.ang[s]-self.cur[s]
            if abs(diff)>0.01:
                step=self._spd if diff>0 else -self._spd
                self.cur[s]=self.ang[s] if abs(step)>=abs(diff) else self.cur[s]+step
                moving=True
        if moving:
            if self._engaged: self._apply_cur()
            self._arrived_ms=None
            if any(round(self.cur[s])!=self._last_pub[s] for s in ('base','hombro','codo')):
                self._publish(); self._last_pub={s:round(self.cur[s]) for s in ('base','hombro','codo')}
            return
        if self._hold or self.RELEASE_MS is None: return
        if self._arrived_ms is None: self._arrived_ms=time.ticks_ms()
        elif self._engaged and time.ticks_diff(time.ticks_ms(), self._arrived_ms)>=self.RELEASE_MS:
            self._release(); self._engaged=False

# =========================================================
class MainApp:
    def __init__(self):
        self.scheduler=Scheduler()
        self.wifi=WiFiManager(WIFI_SSID, WIFI_PASSWORD)
        self.i2c_cam=I2C(0, freq=400_000, scl=Pin(13), sda=Pin(12))
        self.i2c_oled=self.i2c_cam
        self.socket=SocketClient(host=BROKER_HOST, port=BROKER_PORT,
            scheduler=self.scheduler, period_ms=50, priority=0)
        self.pubsub=Node(self.socket, prefix=PREFIX)
        self.watchdog=WatchdogTask(self.scheduler, self.pubsub)
        self.camera=CameraTask(self.scheduler, self.pubsub, self.i2c_cam, period_ms=500, priority=2)
        self.voltage=VoltageTask(self.scheduler, self.pubsub, period_ms=2000, priority=3)
        self.distance=DistanceTask(self.scheduler, self.pubsub, self.i2c_cam, period_ms=200, priority=3)
        self.oled=OLEDTask(self.scheduler, self.pubsub, self.i2c_oled)
        self.carro=CarTask(self.scheduler, self.pubsub)
        self.brazo=ArmTask(self.scheduler, self.pubsub)
    def run(self):
        if not self.wifi.connect(): print("Sin WiFi. Abortando."); return
        if not self.socket.connect(): print("Sin broker. Abortando."); return
        self.pubsub.resubscribe_all()
        print(f"\n{ROBOT_ID} en marcha\n")
        self.scheduler.run()

# =========================================================
from machine import Pin, ADC
_p25=Pin(25, Pin.OUT); _p25.value(1)
_adc_boot=ADC(Pin(29))
import time as _t
_t.sleep_ms(100)
VSYS_BOOT=round(sum(_adc_boot.read_u16() for _ in range(10))/10*(3.3/65535*3.0),3)
print(f"VSYS al boot: {VSYS_BOOT} V")
del _p25,_adc_boot,_t

app=MainApp()
app.run()