//
// Linky read F. Albertsma
// Versie voor mode standard 9600b
// Board: ESP8266
// 1.1.1: mogelijkheid om per veld aan te geven of moet worden opgenomen in de JSON
// 1.1.2: RSSI kan woren opgevraagd
// 1.1.3: ping naar mqtt server toegevoegd. Als geen goed resultaat dan device restarten
// 1.1.3.01: mqtt host ip address in config gebruiken in ping
// 1.1.3.01: mqtt host ip address in config gebruiken in ping, maar nu correct. Code daarvan opgeruimd
// NIEUWE VERSIE ARDUINO EN LIBS, MAAR OUDE SOFTWARE. CHECK OM TE KIJKEN OF DE BASISVERSIE WERKT ZOALS VERWACHT
// 1.1.3.03: add 3 fields for ampere each phase

#include <stdint.h>
#include <stdlib.h>
#include <ESP8266WiFi.h>
#include <ESPping.h>
#include <WiFiClient.h>
#include <PubSubClient.h>
#include <Ticker.h>
#include <EEPROM.h>
#include <ArduinoJson.h>   // make sure you use version 6 !!!!!!!

#include <ESP8266WebServer.h>
#include <ESP8266mDNS.h>
#include <ESP8266HTTPUpdateServer.h>
ESP8266WebServer httpServer(80);
ESP8266HTTPUpdateServer httpUpdater;
const char* update_host = "esp8266-webupdate";

const char* Version = "1.1.3.03";
const char* compile_date = __DATE__ " " __TIME__;
#define nr_networks 2
#define preference_network 0  // this is suppposed to be the network for normal operation
#define uses_config_version 101
#define network_timeout_time 10 // seconds
#define max_network_timeouts 720 // = 720 * 10 each = 2 hours
#define mqtt_timeout_time 2 // seconds
#define max_mqtt_timeouts 10
#define keep_alive_frequency 1800 // 30 minutes
#define ping_frequency 481 // 8 minutes, 1 sec
#define mqtt_buffer_elements 20 // number of elemeents in the circular MQTT receive buffer
#define mqtt_max_receive_length 50 // maximum payload lengte van een ontvangen MQTT bericht
#define mqtt_max_queuename_length 15 // maximale lengte van de input mqtt-queue-names, include \0 terminator
#define lky_skip_frames_after_sending_one 10 // initial value after EEPROM init

void read_config_from_eeprom_2_ram(struct configuration *);
void handle_config(char *);
void my_sscanf (char *, byte, byte **);
void save_config2eeprom();
void network_ticker_interrupt();
void keep_alive_ticker_interrupt();
void ping_ticker_interrupt();
void serial_init();
void read_linky_serial();
void publish_received_data();
void dump_received_data();
void send_keep_alive();
void send_ping(int);
int check_label(char *);
int json_add_remove_field(int, char *);
void dump_json_fields();

struct wifi_nw
  {
    char ssid [15];
    char pwd [40];
    char ip_mqtt_server[16]; // nieuw
    byte valid;
  };

struct configuration
  { byte config_version;
    struct wifi_nw wifi_network[nr_networks]; // first is config network, next is working network
    char my_id[10];
    unsigned int skip_frames;
  } process_config, shadow_config;

// MQTT queues
char device_data_topic [mqtt_max_queuename_length];
char device_dump_topic [mqtt_max_queuename_length];
char device_status_topic [mqtt_max_queuename_length];
char device_config_topic [mqtt_max_queuename_length];

// MQTT circular receiving buffer
char mqtt_circ_buffer_payload [mqtt_buffer_elements][mqtt_max_receive_length];
char mqtt_circ_buffer_channel [mqtt_buffer_elements][mqtt_max_queuename_length];
byte mqtt_mesg_status [mqtt_buffer_elements];
byte curr_read = 0;
byte curr_write = 0; // points to the next writable entry

const int mqttPort = 1883;
byte network_status = 0;

// Serial receive buffer
#define all_messages_size 1750
char all_messages[all_messages_size];
byte lky_rec_state = 0;
unsigned int lky_skip_frames_cnt = 32000;  // force a publish when device is started
byte interactive_linky_request = 0;

WiFiClient mijn_wifi_ding;
PubSubClient mqtt_client(mijn_wifi_ding);
Ticker network_ticker;
Ticker keep_alive_ticker;
Ticker ping_ticker;

char local_ip[16];
char gateway_ip[16];
char device_hostname[10];

byte firmware_update_start = 0;
byte config_has_been_updated;

char mqtt_clientName[10];
IPAddress mqtt_host_ip;
byte active_network = 0;
byte network_ticker_status = 0; // 0:detached 1:attached
static byte network_ticker_tick = 0;
static byte keep_alive_ticker_tick = 0;
static byte ping_ticker_tick = 0;
int network_timeout_counter;
int mqtt_timeout_counter;

int dump_data = 0;

char label [60] [15];
char to_send [60]; // voor 8266: byte
int nr_items;

void restart()
{ //Serial.println("Restarting..");
  ESP.restart();
  //Serial.println("Restart failed.");
}

void reset_board()
{
  ESP.reset();
}

void start_update_server()
{
  firmware_update_start = 1;
}

void mqtt_callback(char* channel, byte* message_raw, unsigned int length)
{
byte i;
char message[100];
char outline[80];

for (i=0;i < length; i++) message[i] = (char)message_raw[i];
message[i] = 0;

if (strlen(message) > mqtt_max_receive_length-1)
  { // fout, te lang bericht
    sprintf (outline, "Incoming message too big: %d, max %d possible", strlen(message), mqtt_max_receive_length-1);
    mqtt_client.publish(device_status_topic, outline);
    return;
  }

if (mqtt_mesg_status[curr_write])
  { // fout, geen ruimte !!
    mqtt_client.publish(device_status_topic, "No space to save incoming MQTT message");
  }
 else
  {
    strcpy (mqtt_circ_buffer_channel[curr_write], channel);
    strcpy (mqtt_circ_buffer_payload[curr_write], message);
    mqtt_mesg_status[curr_write] = 1; // mark it as 'not processed yet'
    if (++curr_write == mqtt_buffer_elements)  // reached end of buffer ?
      {
        curr_write = 0;
      }
  }
}

void setup()
{
delay(2000);

memset (mqtt_mesg_status, 0, sizeof (mqtt_mesg_status)); // nulstellen
keep_alive_ticker.attach(keep_alive_frequency, keep_alive_ticker_interrupt);
ping_ticker.attach(ping_frequency, ping_ticker_interrupt);

// reusable init code:

read_eeprom2ram();
read_config_from_eeprom_2_ram(&process_config);
read_config_from_eeprom_2_ram(&shadow_config);
set_hostname();
init_outputs_and_define_channel_queues();
serial_init();

// nog een betere plek voor vinden als verplaatst naar config!!
strcpy (label[0], "SINSTS");
to_send[0] = 1;
strcpy (label[1], "EASF01");
to_send[1] = 1;
strcpy (label[2], "EASF02");
to_send[2] = 1;
strcpy (label[3], "LTARF");
to_send[3] = 1;
strcpy (label[4], "IRMS1");
to_send[4] = 1;
strcpy (label[5], "IRMS2");
to_send[5] = 1;
strcpy (label[6], "IRMS3");
to_send[6] = 1;

nr_items = 7;
}

void loop()
{
  do_network_mqtt_things();
  do_process_mqtt_incoming();
  read_linky_serial();
  if (lky_rec_state == 2)
    {
      if (lky_skip_frames_cnt >= process_config.skip_frames || interactive_linky_request) // time to publish?
        {
          if (dump_data) dump_received_data();
          publish_received_data();
          if (!interactive_linky_request) lky_skip_frames_cnt = 0; // only reset if it was a regular timed publish
          interactive_linky_request = 0; // reset allways          
        }
       else
        {
          lky_skip_frames_cnt++;
        }
      lky_rec_state = 0;
    }
   else if (lky_rec_state == 3)
          { Serial.end();
            mqtt_client.publish(device_status_topic, "Too many characters received");
            lky_rec_state = 0;
            delay (1000); // erg slordig, maar anders heel veel mqtt berichten
            serial_init();
    }
  if (keep_alive_ticker_tick) send_keep_alive();
  if (ping_ticker_tick) send_ping(0);
  if (firmware_update_start)  do_firmware_upgrade();
}

void publish_received_data()
{
  #define max_field_length 15 // inclusive '\0'
  #define max_data_length 200 // inclusive '\0'
  #define max_horodate_length 20 // inclusive '\0'
  char label[max_field_length];
  char value[max_data_length];
  char horodate[max_horodate_length];

  char *end = all_messages;
  char *start;
  unsigned char crc;
  int status = 0;
  int len;
  int nr_msg_read = 0;

  const size_t capacity = JSON_OBJECT_SIZE(20); // waarschijnlijk teveel
  StaticJsonDocument<capacity> json_doc;

  char output[200];

  while (status == 0)
    {
      crc = 0;
      start = end;
      while (*end != 0x09 && *end != 0)
        {
          crc += (unsigned char) *end;
          end++;
        }
      if (*end == 0)  // end of frame reached !!!
        {
          sprintf (output, "End of frame reached while searching for label");
          status = 2;
          break;
        }
      len = end - start;
      if (len > max_field_length - 1)
        {
          sprintf (output, "Label field too long (>14)");
          status = 3;
          break;
        }
      strncpy (label, start, len);
      label[len] = 0;

      start = ++end; // skip tab character and point to start of data field
      crc += 0x09; // add the tab character

      while (*end != 0x09 && *end != 0)
        {
          crc += (unsigned char) *end;
          end++;
        }
      if (*end == 0)  // end of frame reached !!!
        {
          sprintf (output, "End of frame reached while searching for 1st field data");
          status = 4;
          break;
        }
      len = end - start;
      if (len > max_data_length - 1)
        {
          sprintf (output, "data too long (>199)");
          status = 5;
          break;
        }
      strncpy (value, start, len);
      value[len] = 0;

// check for 3rd field. If there is, then last field was horodata

      if (*(end+2) != 0x0d) // als het einde nog niet in zicht is
        {
          if (strlen(value) > max_horodate_length - 1)
            {
              sprintf (output, "data too long for horodate(>19)");
              status = 5;
              break;
            }
          strcpy (horodate, value); // last field read was horodate
          start = ++end; // skip tab character and point to start of data field
          crc += 0x09; // add the tab character

          while (*end != 0x09 && *end != 0)
            {
              crc += (unsigned char) *end;
              end++;
            }
          if (*end == 0)  // end of frame reached !!!
            {
              sprintf (output, "End of frame reached while searching for 3rd field data");
              status = 4;
              break;
            }
          len = end - start;
          if (len > max_data_length - 1)
            {
              sprintf (output, "data too long (>199)");
              status = 5;
              break;
            }
          strncpy (value, start, len);
          value[len] = 0;
        }

      if (*(end+2) != 0x0d) // als het einde nog niet in zicht is
        {
          sprintf (output, "End of frame expected, but got %02x", *(end+2));
          status = 6;
          break;
        }

      crc += 0x09; // add the tab character
      crc = (crc & 0x3F) + 0x20; // calculate checksum to something that is allways printable ASCII
      end++; // skip space character and point to checksum field
      if ((char)crc != *end) // check checksum field
        {
          sprintf (output, "Checksum not ok, found: %02x, calculated: %02x", *end, crc);
          status = 6;
          break;
        }

      if (check_label(label))
        {
          json_doc[label] = value;
          nr_msg_read++;
        }

      while (*end != 0x0d && *end != 0) // search for start of next item
        {
          end++;
        }
      if (*end == 0 || *(end+1) == 0)  // end of frame reached !!!
        {
          sprintf (output, "End of buffer reached, all data parsed");
          status = 1;
          break;
        }
// if not end of frame, prepare for next message
      end++;
    }

  if (status == 1)
    {
      serializeJson(json_doc, output);
      mqtt_client.publish(device_data_topic, output);
    }
   else
    {
      mqtt_client.publish(device_status_topic, output);
    }
}

void dump_received_data()
{
 char output[310];
 char ff[5];
 int i;

 sprintf (output, "START with %d bytes", strlen(all_messages));
 mqtt_client.publish(device_dump_topic, output);
*output=0;

 for (i=0; i<strlen(all_messages); )
   {
     sprintf (ff, "%02x ", all_messages[i++]);
     strcat (output, ff);
     if (i%25 == 0)
       {
         mqtt_client.publish(device_dump_topic, output);
         *output = 0;
       }
   }
 
 if (i%25) mqtt_client.publish(device_dump_topic, output);
 mqtt_client.publish(device_dump_topic, "END");
}

void read_linky_serial()
{
 static char *buf;
 byte rc;
 
 if (lky_rec_state == 0) // if waiting for start of block character
   {
     while (Serial.available())
       {
         rc = Serial.read();
         if (rc == 0x02) // start of datablock
           {
             buf = all_messages;
             lky_rec_state = 1;
           }         
       }
   }
  else
   { if (lky_rec_state == 1) // process characters until end of block character
      {
        while (Serial.available())
          {
            rc = Serial.read();
            if (rc == 0x03) // end of datablock
              {
                *buf = 0;
                lky_rec_state = 2;
              }
             else
              {
                if (rc != 0x0a) *buf++ = (char) rc;
                if (buf - all_messages > (all_messages_size-1))
                  {
                     lky_rec_state = 3;
                     break;
                  }
              }
          }
      }
   }
}

int check_label(char *label_2_find)
{
 int i;
 char output[50];

// try to find it...
 for (i=0; i<nr_items; i++)
  {
    if (strcmp(label_2_find, label[i]) == 0)
      {
        return (to_send[i]);
      }
  }
// did not find it..
 strcpy (label[nr_items], label_2_find);
 to_send[nr_items] = 0;
 nr_items++;

 return (0);
}

int json_add_remove_field(int add_remove, char *label_2_find)
{
 int i;

// try to find it...
 for (i=0; i<nr_items; i++)
  {
    if (strcmp(label_2_find, label[i]) == 0)
      {
        to_send[i] = (char)add_remove;  // 0: do not send, else do send it
        return (1);
      }
  }
// did not find it..
 return (0);
}

void dump_json_fields()
{
 int i;
 char outline[80];

 for (i=0; i<nr_items; i++)
  {
    sprintf (outline, "%s : %d", label[i], to_send[i]);
    mqtt_client.publish(device_status_topic, outline);
  }
}

void do_firmware_upgrade()
{
  switch (firmware_update_start)
    { case 1:  //Serial.println("Starting update server..");
               MDNS.begin(update_host);
               httpUpdater.setup(&httpServer);
               httpServer.begin();
               MDNS.addService("http", "tcp", 80);
               firmware_update_start = 2;
               break;
      case 2:  httpServer.handleClient();
      default: break;
    }
}

void read_eeprom2ram()
{
  EEPROM.begin(512);  // copy eeprom to volatile memory
}

void read_config_from_eeprom_2_ram(struct configuration *dest)
{
  int size = sizeof (struct configuration);
  char *p = (char *)dest;
  int i;

  memset (dest, 0, size); // clear memory
  if (uses_config_version == EEPROM.read(0)) //get config version number from EEPROM, is first byte
      for (i=0; i<size; i++) *p++ = EEPROM.read(i);
   else
      update_or_init_config(EEPROM.read(0), uses_config_version, dest);
}

void config_copy_shadow_2_process()
{
  int size = sizeof (struct configuration);
  char *p = (char *)&process_config;
  char *s = (char *)&shadow_config;
  int i;

  for (i=0; i<size; i++) *p++ = *s++;
}

void init_default_network(struct configuration *dest)
{
  strcpy (dest->wifi_network[0].ssid, "ssid1");  // prefered network
  strcpy (dest->wifi_network[0].pwd, "pwd1");
  strcpy (dest->wifi_network[0].ip_mqtt_server, "10.0.0.25");
  dest->wifi_network[0].valid = 1;

  strcpy (dest->wifi_network[1].ssid, "ssid2");
  strcpy (dest->wifi_network[1].pwd, "pwd2");
  strcpy (dest->wifi_network[1].ip_mqtt_server, "10.0.0.25");
  dest->wifi_network[1].valid = 1;
}

void init_default_config(struct configuration *dest)
{
  memset (dest, 0, sizeof (struct configuration)); // clear memory

  dest->config_version = uses_config_version;
  strcpy (dest->my_id, "lky/0");

  init_default_network(dest);
  dest->skip_frames = lky_skip_frames_after_sending_one;

  strcpy (mqtt_clientName, dest->my_id);  // werkt dat met '/' in de naam??
}

void handle_config(char *mesg)
{
char outline[80];
byte i;
byte *t[10];

//Serial.print("it's a config: ");
//Serial.println(mesg);

if (mesg[0] == '?')  display_all_config();

if (!(strncmp(mesg, "req", 3))) // data requested?
  { interactive_linky_request = 1;
  }

if (!(strncmp(mesg, "lkyskip=", 8))) // set skip frames after publish
  { shadow_config.skip_frames = atoi (&mesg[8]);
  // normally we should not write directly to proces_config, but in this case it should work instantly...testing content is useless, the atoi it will allways come up with a value...
    process_config.skip_frames = atoi (&mesg[8]);
    lky_skip_frames_cnt = process_config.skip_frames; // force an instant publish
    sprintf (outline, "Linky skip frames changed to: %d", shadow_config.skip_frames);
    mqtt_client.publish(device_status_topic, outline);
  }
if (!(strncmp(mesg, "dumpdata=", 9))) // set datadump option
  { dump_data = atoi (&mesg[9]);
  // normally we should not write directly to proces_config, but in this case it should work instantly...testing content is useless, the atoi it will allways come up with a value...
    sprintf (outline, "Linky dumpdata option set to: %d", dump_data);
    mqtt_client.publish(device_status_topic, outline);
  }
if (!(strncmp(mesg, "id=", 3))) // set id of device, will be active after reboot
  { strcpy (shadow_config.my_id, &mesg[3]);
    sprintf (outline, "Device_id: %s", shadow_config.my_id);
    mqtt_client.publish(device_status_topic, outline);
  }
if (!(strncmp(mesg, "ssid0=", 6))) // set first wifi network ssid
  { strcpy (shadow_config.wifi_network[0].ssid, &mesg[6]);
    sprintf (outline, "First WiFi ssid: %s", shadow_config.wifi_network[0].ssid);
    mqtt_client.publish(device_status_topic, outline);
  }
if (!(strncmp(mesg, "network_pwd0=", 13))) // set first wifi network password. Zorg ervoor enkele quotes in de commandline van mosquitto_pub te gebruiken: mosquitto_pub -q 2 -t dim/2/cf -m 'network_pwd=blabli!ablablabla12334'
  { strcpy (shadow_config.wifi_network[0].pwd, &mesg[13]);
    sprintf (outline, "First WiFi password: %s", shadow_config.wifi_network[0].pwd);
    mqtt_client.publish(device_status_topic, outline);
  }
if (!(strncmp(mesg, "mqtt_ip0=", 9))) // set firstwifi network mqtt broker ip
  { strcpy (shadow_config.wifi_network[0].ip_mqtt_server, &mesg[9]);
    sprintf (outline, "First MQTT server: %s", shadow_config.wifi_network[0].ip_mqtt_server);
    mqtt_client.publish(device_status_topic, outline);
  }
if (!(strncmp(mesg, "ssid1=", 6))) // set second wifi network ssid
  { strcpy (shadow_config.wifi_network[1].ssid, &mesg[6]);
    sprintf (outline, "Second WiFi ssid: %s", shadow_config.wifi_network[1].ssid);
    mqtt_client.publish(device_status_topic, outline);
  }
if (!(strncmp(mesg, "network_pwd1=", 13))) // set second wifi network password. Zorg ervoor enkele quotes in de commandline van mosquitto_pub te gebruiken: mosquitto_pub -q 2 -t dim/2/cf -m 'network_pwd=blabli!ablablabla12334'
  { strcpy (shadow_config.wifi_network[1].pwd, &mesg[13]);
    sprintf (outline, "Second WiFi password: %s", shadow_config.wifi_network[1].pwd);
    mqtt_client.publish(device_status_topic, outline);
  }
if (!(strncmp(mesg, "mqtt_ip1=", 9))) // set second wifi network mqtt broker ip
  { strcpy (shadow_config.wifi_network[1].ip_mqtt_server, &mesg[9]);
    sprintf (outline, "Second MQTT server: %s", shadow_config.wifi_network[1].ip_mqtt_server);
    mqtt_client.publish(device_status_topic, outline);
  }

if (!(strncmp(mesg, "rssi", 4))) // request RSSI
  { sprintf (outline, "RSSI: %d dBm", WiFi.RSSI());
    mqtt_client.publish(device_status_topic, outline);
  }

if (!(strncmp(mesg, "ping", 4))) // execute ping to mqtt host and return info
  { 
    send_ping(1); // 
  }

if (!(strncmp(mesg, "add_field=", 10))) // add a field to the JSON msg
  { if (json_add_remove_field (1,&mesg[10]))
      {
        sprintf (outline, "JSON field added: %s", &mesg[10]);
      }
     else
      {
        sprintf (outline, "JSON field not in Linky data so not added: %s", &mesg[10]);
      }
   mqtt_client.publish(device_status_topic, outline);
  }
if (!(strncmp(mesg, "remove_field=", 13))) // add a field to the JSON msg
  { if (json_add_remove_field (0,&mesg[13]))
      {
        sprintf (outline, "JSON field removed: %s", &mesg[13]);
      }
     else
      {
        sprintf (outline, "JSON field not in Linky data so not removed: %s", &mesg[13]);
      }
   mqtt_client.publish(device_status_topic, outline);
  }
if (!(strncmp(mesg, "dump_json_fields", 16))) // start the update web server
  {
    dump_json_fields();
  }

if (!(strncmp(mesg, "save", 4))) // save to eeprom and reread eprom to config struct
  { save_config2eeprom();
  }

if (!(strncmp(mesg, "init_network", 12))) // only init network settings. Needed when a new image with new network settings is implemented
  { init_default_network(&shadow_config);
    mqtt_client.publish(device_status_topic, "Init network done, needs save and reset to get everything active");
  }

if (!(strncmp(mesg, "init_all", 8))) // get an empty config, except for network
  { init_default_config(&shadow_config);
    mqtt_client.publish(device_status_topic, "Init done, needs save and reset to get everything active");
  }

if (!(strncmp(mesg, "restart", 7))) // restarting device, doesn't always work well
  { mqtt_client.publish(device_status_topic, "Restarting now");
    // alle uitgangen uitzetten?
    restart();
  }
if (!(strncmp(mesg, "reset", 5))) // reset device
  { mqtt_client.publish(device_status_topic, "Reseting now");
    // alle uitgangen uitzetten?
    reset_board();
  }
if (!(strncmp(mesg, "update_firmware", 15))) // start the update web server
  { mqtt_client.publish(device_status_topic, "Starting webserver");
    start_update_server();
  }
if (!(strncmp(mesg, "activate_shadow_config", 22))) // activate the shadow config
  { mqtt_client.publish(device_status_topic, "Activate shadow config");
    activate_shadow_config();
  }
if (!(strncmp(mesg, "refresh_shadow_config", 21))) // refresh the shadow config from eeprom, very usefull when wanting to start over again
  { mqtt_client.publish(device_status_topic, "Refresh shadow config");
    read_config_from_eeprom_2_ram(&shadow_config);
    mqtt_client.publish(device_status_topic, "Refresh shadow config done");
  }
}

void save_config2eeprom()
{
char outline[80];
int size = sizeof (struct configuration);
char *p = (char *)&process_config;
int i;

if (size < 512) // max memsize
  {
    sprintf (outline, "Saving to EEPROM, %d bytes", size);
    mqtt_client.publish(device_status_topic, outline);
    for (i=0; i<size; i++) EEPROM.write(i, *p++);
    sprintf (outline, "Committing to EEPROM");
    mqtt_client.publish(device_status_topic, outline);
    EEPROM.commit(); // use commit to NOT free the ram copy of the eeprom content
    sprintf (outline, "Config saved to EEPROM, now reading in again and restoring to config");
    mqtt_client.publish(device_status_topic, outline);
    read_config_from_eeprom_2_ram(&process_config);
    read_config_from_eeprom_2_ram(&shadow_config);
    sprintf (outline, "EEPROM read from config done");
  }
 else
  {
    sprintf (outline, "Config is bigger than EEPROM size, not saving");
  }
mqtt_client.publish(device_status_topic, outline);
}

void my_sscanf (char *in, byte num, byte **var)
{
char own_buffer[100];  // should have our own copy because we're modifying it...
char *start = own_buffer;
char *eind = own_buffer;
byte i;

strcpy (own_buffer, in);

for (i=0; i<num; i++)
  {
    while (1)
      {
        if (*eind == ',' || *eind == 0) break;
        eind++;
      }

    *eind = 0; //terminate string
    *var[i] = atoi (start);
    start = eind+1;
    eind = start;
  }
}

void display_all_config()
{
  cfg_print_network();
  cfg_print_misc();
}

void cfg_print_misc()
{
  char outline[100];

    sprintf (outline, "Device %s is alive at %s, version %s, gateway is %s", shadow_config.my_id, local_ip, Version, gateway_ip);
    mqtt_client.publish(device_status_topic, outline);
    sprintf (outline, "Compiled: %s", compile_date);
    mqtt_client.publish(device_status_topic, outline);
    sprintf (outline, "ID: %s", shadow_config.my_id);
    mqtt_client.publish(device_status_topic, outline);
    sprintf (outline, "Config version: %d", shadow_config.config_version);
    mqtt_client.publish(device_status_topic, outline);
    sprintf (outline, "Linky skip frames: %d", shadow_config.skip_frames);
    mqtt_client.publish(device_status_topic, outline);
    sprintf (outline, "Config size: %d", sizeof (struct configuration));
    mqtt_client.publish(device_status_topic, outline);
}

void cfg_print_network()
{
  char outline[100];
  byte i;
  for (i=0; i<nr_networks; i++)
    { sprintf (outline, "Network %d: SSID:%s, PWD:%s, MQTT-server: %s, valid:%d", i, shadow_config.wifi_network[i].ssid, shadow_config.wifi_network[i].pwd, shadow_config.wifi_network[i].ip_mqtt_server, shadow_config.wifi_network[i].valid);
      mqtt_client.publish(device_status_topic, outline);
    }
}

void network_ticker_interrupt()
{
  network_ticker_tick = 1;
}

void keep_alive_ticker_interrupt()
{
  keep_alive_ticker_tick = 1;
}

void ping_ticker_interrupt()
{
  ping_ticker_tick = 1;
}

void init_outputs_and_define_channel_queues()
{
// define data queue names
sprintf (device_data_topic, "%s/dt", process_config.my_id);
sprintf (device_dump_topic, "%s/dump", process_config.my_id);

// define outgoing status and incoming config channel names
sprintf (device_status_topic, "%s/st", process_config.my_id);
sprintf (device_config_topic, "%s/cf", process_config.my_id);
}

void do_network_mqtt_things()
{
  int ret;

  switch (network_status) // remember to put the mostly used status as first case !!
    {
      case 100: // Final state, everything is ok
               if (!mqtt_client.connected())
                 { network_status = 12; // just stay connected to the same network and connect again to MQTT
                 }
               if ((WiFi.status()!= WL_CONNECTED))
                 { network_status = 0; // just connect to the same network again and to the hole stuff over again
                   break;
                 }
               mqtt_client.loop();
               break;

      case  0: // just restarted
               WiFi.mode(WIFI_STA);
               WiFi.hostname(device_hostname); // DHCP Hostname (useful for finding device for static lease)
               //Serial.println("WiFi constants set");
               network_timeout_counter = 0;
               network_status = 1;
               break;

      case  1: // init connection
               ret = WiFi.disconnect();
               //Serial.print("return status of WiFi.disconnect: ");
               //Serial.println(ret, DEC);
               //Serial.print("Preparing SSID: ");
               //Serial.println(process_config.wifi_network[active_network].ssid);
               ret = WiFi.begin(process_config.wifi_network[active_network].ssid, process_config.wifi_network[active_network].pwd);
               //Serial.print("return status of WiFi.begin: ");
               //Serial.println(ret, DEC);
               network_ticker_status = 1;
               network_ticker_tick = 0;
               network_ticker.attach(network_timeout_time, network_ticker_interrupt);
               network_status = 3;
               break;

      case  3: // waiting for connection
               if (WiFi.status() == WL_CONNECTED)
                 {
                  network_ticker_status = 0;
                  network_ticker_tick = 0;
                  network_ticker.detach();
                  network_status = 10;
                  //Serial.println ("case 3: Connected!");
                  break;
                 }
                else
                 {
                   if (network_ticker_tick) // timeout raised
                     {
                       if (++network_timeout_counter == max_network_timeouts)
                         { network_status = 99;
                         }
                        else
                         { network_status = 5;
                           network_ticker_status = 0;
                           network_ticker.detach();
                         }
                       //Serial.print("Network timeout received, count: ");
                       //Serial.println(network_timeout_counter);
                     }
                    // no timeout yet, just keep waiting
                 }
               break;

      case  5: // prepare for next network
               //Serial.println("Trying next network");
               if (++active_network == nr_networks) active_network = 0;
               network_status = 1;
               break;

      case 10: // Connected to network, now prepare MQTT connection
               //Serial.print("Connected to SSID: ");
               //Serial.println(process_config.wifi_network[active_network].ssid);
               sprintf(local_ip, "%d.%d.%d.%d", WiFi.localIP()[0], WiFi.localIP()[1], WiFi.localIP()[2], WiFi.localIP()[3] );
               sprintf(gateway_ip, "%d.%d.%d.%d", WiFi.gatewayIP()[0], WiFi.gatewayIP()[1], WiFi.gatewayIP()[2], WiFi.gatewayIP()[3] );
               //Serial.println("Prepare MQTT");
//               mqtt_client.setServer(active_network ? process_config.wifi_network[active_network].ip_mqtt_server : gateway_ip, mqttPort); // if setup-network (active_network==0) then use the accesspoints ip, else take it from the config
               mqtt_client.setServer(process_config.wifi_network[active_network].ip_mqtt_server, mqttPort);
               mqtt_client.setCallback(mqtt_callback);
               network_status = 12;
               break;

      case 12: // make MQTT connection and set timer
               //Serial.print("Connecting to MQTT: ");
               mqtt_timeout_counter = 0;
               network_ticker_status = 1;
               network_ticker_tick = 0;
               network_ticker.attach(network_timeout_time, network_ticker_interrupt);
               ret = mqtt_client.connect(mqtt_clientName);
               //Serial.print("return status of mqtt_client.connect: ");
               //Serial.println(ret, DEC);
               network_status = 14;
               break;

      case 14: // waiting for MQTT connection
               if (mqtt_client.connected())
                 {
                  network_ticker_status = 0;
                  network_ticker_tick = 0;
                  network_ticker.detach();
                  network_status = 50;
                  //Serial.println ("case 14: MQTT Connected!");
                  mqtt_host_ip.fromString(process_config.wifi_network[active_network].ip_mqtt_server);
                  break;
                 }
                else
                 {
                   if (network_ticker_tick) // timeout raised
                     {
                       if (++mqtt_timeout_counter == max_mqtt_timeouts)
                         { network_status = 5; // maybe another network will have a broker running?
                           //Serial.println("Too many timeouts on MQTT connection attempts, trying other network");
                         }
                        else
                         { // retry connect
                           ret = mqtt_client.connect(mqtt_clientName);
                           //Serial.print("return status of mqtt_client.connect: ");
                           //Serial.println(ret, DEC);
                         }
                     }
                    // no timeout yet, just keep waiting
                 }
               break;

      case 50: // All connected, report myself to the broker and subscribe to queues
               { byte i;
                 char outline[100];

                 //Serial.println("MQTT connected");
                 sprintf (outline, "Device %s is alive at %s, version %s, gateway is %s", process_config.my_id, local_ip, Version, gateway_ip);
                 mqtt_client.publish(device_status_topic, outline);
                 sprintf (outline, "Compiled on %s", compile_date);
                 mqtt_client.publish(device_status_topic, outline);
                 mqtt_client.subscribe(device_config_topic);

                 if (config_has_been_updated)
                   {
                     sprintf (outline, "Config has been %s to version %d", config_has_been_updated == 1 ? "upgraded" : "freshly initialized", uses_config_version);
                     mqtt_client.publish(device_status_topic, outline);
                     config_has_been_updated = 0;
                   }

                 network_status = 100; // final state
               }
               break;

      case 99: // many, many timeouts where raised
               //Serial.println("Sorry, had to reset for too much network timeouts");
               reset_board();  // maybe this helps
               break;

      default: break;
    }
}

void send_keep_alive()
{
  keep_alive_ticker_tick = 0;
  mqtt_client.publish(device_status_topic, "Alive");
  // test if still connected to preference-network. If not then try to connect to it..
  if (active_network != preference_network)
    {
      mqtt_client.publish(device_status_topic, "Connecting to prefered network again"); // maybe this will not be sent anymore because of netwerk-switching
      active_network = 0;
      network_status = 1;
    }
}

void send_ping(int reply_with_info)
{
  char outline[100];
 
  ping_ticker_tick = 0;
  if (reply_with_info)
    {
      sprintf (outline, "IPadress to ping: %d.%d.%d.%d", mqtt_host_ip[0], mqtt_host_ip[1], mqtt_host_ip[2], mqtt_host_ip[3] );
      mqtt_client.publish(device_status_topic, outline);
    }

  if (Ping.ping(mqtt_host_ip,1) <= 0)   // als geen reply, connect helemaal opnieuw
    {
      mqtt_client.publish(device_status_topic, "Ping did not work. restarting network again"); // deze komt als het goed is nooit weg..
      network_status = 0;
      active_network = 0;
    }
   else
    {
      if (reply_with_info)
        {
          sprintf (outline, "Ping avg: %.2f", Ping.averageTime());
          mqtt_client.publish(device_status_topic, outline);
        }
    }
 }

void activate_shadow_config()
{
  config_copy_shadow_2_process();
  set_hostname();
  init_outputs_and_define_channel_queues();
  network_status = 0;
  active_network = 0;
}

byte read_mqtt_msg_from_buffer (char *channel, char *out)
{
  if (mqtt_mesg_status[curr_read]) // if data available
    {
      strcpy (channel, mqtt_circ_buffer_channel[curr_read]);
      strcpy (out, mqtt_circ_buffer_payload[curr_read]);
      mqtt_mesg_status[curr_read] = 0;
      if (++curr_read == mqtt_buffer_elements)  // reached end of buffer
        {
          curr_read = 0;
        }
      return 1;
    }
   else
    { return 0;  // no data available
    }
}

void do_process_mqtt_incoming()
{
  byte i;
  char channel[mqtt_max_queuename_length]; // deze misschien globaal of static maken omdat snellere definitie (static vs stack)
  char mesg[mqtt_max_receive_length]; // deze misschien globaal  of static maken omdat snellere definitie (static vs stack)

  if (read_mqtt_msg_from_buffer (channel, mesg))
    { 
       handle_config(mesg);
    }
}

void set_hostname()
{ char *s = process_config.my_id;
  char *d = device_hostname;

  while (*s)
    {
      if ((*s >= 'a' && *s <= 'z') || (*s >= 'A' && *s <= 'Z') || (*s >= '0' && *s <= '9'))
        {
          *d = *s;
        }
       else
        {
          *d = '_';
        }

      d++;
      s++;
    }
  *d = 0; // end the string
}

void update_or_init_config(byte current_eeprom_version, byte needed_version, struct configuration *dest)
{ // function tries to use as much as possible from the old config
  // first define the OLD config structure. Pitty is this consumes RAM for a 1-time action..

  struct configuration_old
  { byte config_version;
    struct wifi_nw wifi_network[nr_networks];
    char my_id[10];
  } old_eeprom_process_config;

// copy config data from EEPROM to new configstructure in RAM
// depending on the changes, this section can be simple or item-by-item

  if (current_eeprom_version == 100 && needed_version == 101)
    {
      int size = sizeof (struct configuration_old); // only copy the 'real' old config-data
      char *p = (char *)dest;
      int i;

      for (i=0; i<size; i++) *p++ = EEPROM.read(i);
// new in config 101:
      dest->config_version = needed_version;
      dest->skip_frames = lky_skip_frames_after_sending_one;

      config_has_been_updated = 1;
    }
   else
    {
      init_default_config(dest);
      config_has_been_updated = 2;
    }
}

void serial_init()
{
  Serial.begin(9600,SERIAL_7E1,SERIAL_RX_ONLY,1,false);
//  U0C0 = BIT(UCRXI) | BIT(UCBN) | BIT(UCBN+1) | BIT(UCSBN); // Inverse RX
}
