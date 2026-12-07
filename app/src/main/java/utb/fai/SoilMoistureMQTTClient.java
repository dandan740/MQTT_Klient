package utb.fai;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;
import utb.fai.Types.FaultType;

/**
 * Trida MQTT klienta pro mereni vhlkosti pudy a rizeni zavlazovaciho systemu. 
 * 
 * V teto tride implementuje MQTT klienta
 */
public class SoilMoistureMQTTClient {

    // MQTT klient pro komunikaci s brokerem
    private MqttClient client;

    // API pro senzory a zavlazovaci system
    private HumiditySensor humiditySensor;
    private IrrigationSystem irrigationSystem;
    private final Object humidityLock = new Object();
    private final Object irrigationLock = new Object();
    private ScheduledExecutorService scheduler;
    private ExecutorService commandExecutor;
    private ScheduledFuture<?> irrigationStopTask;
    private long irrigationTimerGeneration;

    /**
     * Vytvori instacni tridy MQTT klienta pro mereni vhlkosti pudy a rizeni
     * zavlazovaciho systemu
     * 
     * @param sensor     Senzor vlhkosti
     * @param irrigation Zarizeni pro zavlahu pudy
     */
    public SoilMoistureMQTTClient(HumiditySensor sensor, IrrigationSystem irrigation) {
        this.humiditySensor = sensor;
        this.irrigationSystem = irrigation;
    }

    /**
     * Metoda pro spusteni klienta
     */
    public void start() {
        try {
            client = new MqttClient(Config.BROKER, Config.CLIENT_ID);
            client.setCallback(new MqttCallback() {
                @Override
                public void connectionLost(Throwable cause) {
                    System.err.println("MQTT connection lost: " + cause.getMessage());
                }

                @Override
                public void messageArrived(String topic, MqttMessage message) {
                    String command = new String(message.getPayload(), StandardCharsets.UTF_8);
                    commandExecutor.execute(() -> handleCommand(command));
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                }
            });
            client.connect();
            scheduler = Executors.newScheduledThreadPool(2);
            commandExecutor = Executors.newSingleThreadExecutor();
            client.subscribe(Config.TOPIC_IN);
            scheduler.scheduleAtFixedRate(this::sendHumidity, 0, 10, TimeUnit.SECONDS);
        } catch (MqttException e) {
            if (scheduler != null) {
                scheduler.shutdownNow();
                scheduler = null;
            }
            if (commandExecutor != null) {
                commandExecutor.shutdownNow();
                commandExecutor = null;
            }
            System.err.println("Unable to start MQTT client: " + e.getMessage());
        }
    }

    private void handleCommand(String command) {
        switch (command) {
            case Config.REQUEST_GET_HUMIDITY:
                sendHumidity();
                break;
            case Config.REQUEST_GET_STATUS:
                boolean active;
                synchronized (irrigationLock) {
                    active = irrigationSystem.isActive();
                }
                sendIrrigationStatus(active);
                break;
            case Config.REQUEST_START_IRRIGATION:
                startIrrigation();
                break;
            case Config.REQUEST_STOP_IRRIGATION:
                stopIrrigation(false, -1);
                break;
            default:
                break;
        }
    }

    private void sendHumidity() {
        float humidity;
        boolean hasFault;
        synchronized (humidityLock) {
            humidity = humiditySensor.readRAWValue();
            hasFault = humiditySensor.hasFault();
        }
        if (hasFault) {
            publish(Config.RESPONSE_FAULT + ";" + FaultType.HUMIDITY_SENSOR_FAULT);
            return;
        }
        publish(Config.RESPONSE_HUMIDITY + ";" + Float.toString(humidity));
    }

    private void startIrrigation() {
        Boolean active = null;
        boolean hasFault = false;
        synchronized (irrigationLock) {
            boolean wasActive = irrigationSystem.isActive();
            if (!wasActive) {
                irrigationSystem.activate();
                if (irrigationSystem.hasFault()) {
                    hasFault = true;
                } else {
                    active = irrigationSystem.isActive();
                    if (active) {
                        scheduleIrrigationStop();
                    }
                }
            } else {
                active = true;
                scheduleIrrigationStop();
            }
        }
        if (hasFault) {
            publishFault(FaultType.IRRIGATION_SYSTEM_FAULT);
        } else if (active != null) {
            sendIrrigationStatus(active);
        }
    }

    private void scheduleIrrigationStop() {
        irrigationTimerGeneration++;
        if (irrigationStopTask != null) {
            irrigationStopTask.cancel(false);
        }

        long generation = irrigationTimerGeneration;
        irrigationStopTask = scheduler.schedule(
                () -> stopIrrigation(true, generation), 30, TimeUnit.SECONDS);
    }

    private void stopIrrigation(boolean automatic, long generation) {
        Boolean active = null;
        boolean hasFault = false;
        synchronized (irrigationLock) {
            if (automatic && generation != irrigationTimerGeneration) {
                return;
            }

            if (irrigationStopTask != null) {
                irrigationStopTask.cancel(false);
                irrigationStopTask = null;
            }
            irrigationTimerGeneration++;

            if (irrigationSystem.isActive()) {
                irrigationSystem.deactivate();
                if (irrigationSystem.hasFault()) {
                    hasFault = true;
                } else {
                    active = irrigationSystem.isActive();
                }
            } else {
                active = false;
            }
        }
        if (hasFault) {
            publishFault(FaultType.IRRIGATION_SYSTEM_FAULT);
        } else if (active != null) {
            sendIrrigationStatus(active);
        }
    }

    private void sendIrrigationStatus(boolean active) {
        publish(Config.RESPONSE_STATUS + ";" + (active ? "irrigation_on" : "irrigation_off"));
    }

    private void publishFault(FaultType fault) {
        publish(Config.RESPONSE_FAULT + ";" + fault);
    }

    private void publish(String payload) {
        try {
            if (client != null && client.isConnected()) {
                client.publish(Config.TOPIC_OUT, payload.getBytes(StandardCharsets.UTF_8), 0, false);
            } else {
                System.err.println("Unable to publish MQTT message while disconnected: " + payload);
            }
        } catch (MqttException e) {
            System.err.println("Unable to publish MQTT message: " + e.getMessage());
        }
    }

}
