#include<stdio.h>
#include<time.h>
#include<sys/socket.h>
#include<sys/types.h>
#include<arpa/inet.h>
#include<netinet/in.h>
#include<unistd.h>
#include<string.h>
#include<stdlib.h>
#include<thread> //c++ bibliothek fuer Multithreading

#include "messages.h"

#define SERV_PORT atoi(argv[1])
#define TARGET_PORT atoi(argv[2])
#define UDP_PORT atoi(argv[3])
#define UDP_TARGET_PORT atoi(argv[4])
#define FALSE 0
#define TRUE 1

void sync_data(struct msg_clock *msg, struct data *local_data)
{
	/*
	 * In dieser Funktion werden die lokalen Daten nach der eingehenden Nachricht aktualisiert
	 * und die Daten werden an das msg_clock struct aktualisiert
	 * um diese Nachricht an den folgenden Prozess zu schicken.
	 */
	if(local_data->timestamp < msg->timestamp) //der Zeitstempel wird auf den hoeheren Wert+1 gesetzt.
	{
		local_data->timestamp = (msg->timestamp)++;
		printf("Uhrensynchronisierung: %lis\n", local_data->timestamp);
	}
	msg->timestamp = local_data->timestamp;
	/*
	if(local_data->sequenceNumber != msg->sequenceNumberM)
	{
		local_data->sequenceNumber = msg->sequenceNumberM;
		printf("Aktualisierung der Sequenznummer: %li\n", local_data->sequenceNumber);
	}
	*/
}

void handle_message(int listenfd, struct msg_clock *msg, struct data *local_data)
{
	/*
	 * Es wird gewartet bis eine Nachricht eingeht, wenn dann wird ueberprueft ob es sich um eine Multicast Nachricht handelt oder nicht.
	 * Wenn ja, dann wird die Sequenznummer ueberprueft, wenn sie stimmt wird mit ACK geantwortet ansonsten mit NACK.
	 */
	ssize_t status;

	while(1)
	{
		if((status = recv(listenfd, msg, sizeof(*msg), MSG_WAITALL)) <= 0)
		{
			perror("Fehler beim Empfangen von Daten!\n");
			exit(1);
		}
		printf("Neue Nachricht empfangen: timestamp: %li\n", msg->timestamp);
		printf("lokale Daten: timestamp: %li, sequenceNumber: %li\n", local_data->timestamp, local_data->sequenceNumber);

		sync_data(msg, local_data);
	}
}

int tcp_client(struct data *local_data, struct msg_clock *msg, int target_port)
{
	/*
	 * Diese funktion soll die Logik implementieren, den eigenen Zeitstempel an den anderen Prozess zu schicken.
	 * sie dient dem anderen Prozess gegenueber als Client.
	 * Es soll der Timer jede Sekunde um eins erhoeht werden und alle fuenf Sekunden soll eine Nachricht verschickt werden.
	 */
	struct sockaddr_in target;

	target.sin_family = AF_INET;
	target.sin_port = htons(target_port);
	inet_pton(AF_INET, "127.0.0.1", &target.sin_addr);

	int sockfd = socket(AF_INET, SOCK_STREAM, 0); //TCP-Socket fuer den Zielport

	if(sockfd < 0)
	{
		perror("Fehler beim Erstellen eines sockets fuer den Zielport!\n");
		exit(1);
	}

	//hier erfolgt der Verbindungsaufbau zum Zielport
	//Endlosschleife bis eine Verbindung zu stande gekommen ist.
	do {} while(connect(sockfd, (struct sockaddr*) &target, sizeof(target)) < 0);

	printf("Eine Verbindung wurde aufgebaut!\n");

	while(1)
	{
		if (local_data->timestamp%5==0)
		{
			send(sockfd, msg, sizeof(*msg), 0);
		}
		sleep(1); //eine sekunde warten
		(local_data->timestamp)++; //jede sekunde um eins inkrementieren

		sync_data(msg, local_data); //hier werden die Werte der Nachricht mit lokalen Werten ueberprueft und synchronisiert.
	}

	close(sockfd); //wenn keine Nachrichten mehr gesendet werden.
}

void multicast_client(struct sockaddr_in *multicastaddr, struct msg_M *msgM, int multicastfd, struct data *local_data, int listen_port)
{
	int sendfd;
	struct sockaddr_in cli, snd;
	char resp[5];
	char nack[] = "NACK";
	char ack[] = "ACK\0";


	int reuse = 1;
	int loop = 1;
	int ttl = 10;

	// UDP-Socket erstellen
	if ((multicastfd = socket(AF_INET, SOCK_DGRAM, 0)) < 0) {
		perror("Socket creation failed");
		exit(1);
	}

	//struct um den Prozess zu initialisieren
	bzero(multicastaddr, sizeof(*multicastaddr));
	multicastaddr->sin_family = AF_INET;
	multicastaddr->sin_addr.s_addr = INADDR_ANY;
	multicastaddr->sin_port = htons(listen_port);

	// Option 1: Port-Wiederverwendung erlauben (wichtig für Multicast)
	if (setsockopt(multicastfd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
		perror("SO_REUSEADDR fehlgeschlagen");
		exit(1);
	}

	// Socket an Adresse binden
	if(bind(multicastfd, (struct sockaddr *) multicastaddr, sizeof(*multicastaddr)) < 0)
	{
		perror("Fehler beim binden an Adresse\n");
	}

	//Nachricht empfangen
	ssize_t n; //eingehende Nachricht
	int m; //sendende nachricht
	socklen_t len = sizeof(*multicastaddr);

	//Nachricht empfangen
	//empfangen funktioniert immer noch nicht!
	recvfrom(multicastfd, msgM, sizeof(*msgM), 0, (struct sockaddr *) &cli, &len);

	//ueberpruefe ob die Sequenznummer stimmt
	if(msgM->sequenceNumberM==local_data->sequenceNumber)
	{
		//strcpy(resp, "ACK\0");
		strncpy(resp, ack, strlen(ack));
	}
	else
	{
		//strcpy(resp, "NACK");
		strncpy(resp, nack, strlen(nack));
	}

	printf("Nachricht erhalten: sequenznummer: %li, Nachricht: %s\n", msgM->sequenceNumberM, msgM->message);

	close(multicastfd);
}

void send_multicast_response(struct msg_M *msgM, struct data *local_data, int listen_port, int target_port, struct msg_M_response *msgResp)
{
	int sockfd;
	int reuse = 1;
	struct sockaddr_in saddr, scli;
	socklen_t len = sizeof(scli);
	char resp[16];

	sockfd = socket(AF_INET, SOCK_DGRAM, 0);

	saddr.sin_family = AF_INET;
	saddr.sin_port = htons(target_port);
	inet_pton(AF_INET, "localhost", &saddr.sin_addr);

	bind(sockfd, (struct sockaddr *) &saddr, sizeof(saddr));

	// Option 1: Port-Wiederverwendung erlauben (wichtig für Multicast)
	if (setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
		perror("SO_REUSEADDR fehlgeschlagen");
		exit(1);
	}

	//portnummer an die Antwort Nachricht anhaengen
	msgResp->port=listen_port;

	//ueberpruefe ob die Sequenznummer stimmt
	if(msgM->sequenceNumberM==local_data->sequenceNumber)
	{
		//strcpy(resp, "ACK\0");
		msgResp->ack=1;
	}
	else
	{
		//strcpy(resp, "NACK");
		msgResp->ack=0;
	}

	//sequenznummer aktualisieren
	local_data->sequenceNumber++;

	sendto(sockfd, msgResp, sizeof(*msgResp), 0, (struct sockaddr *) &saddr, sizeof(saddr));

	printf("Antwort verschickt: port: %i, ack=%i\n", msgResp->port, msgResp->ack);
	//printf("Antwort verschickt: sequenzNummer: %lu, Nachricht: %s, isMessage: %i\n", msgM->sequenceNumberM, msgM->message, msgM->isMessage);

	//close(sockfd);
}

void run_multicast_client(struct sockaddr_in *multicastaddr, struct msg_M *msgM, int multicastfd, struct data *local_data, int listen_port, int target_port, struct msg_M_response *msgResp)
{
	while(1)
	{
		multicast_client(multicastaddr, msgM, multicastfd, local_data, listen_port);
		send_multicast_response(msgM, local_data, listen_port, target_port, msgResp);
	}
}
	
int main(int argc, char **argv)
{
	//wenn die argumente nich korrekt angegeben wurden
	if(argc != 5)
	{
		perror("usage: ./lamportsUhr <SERVER_PORT> <TARGET_PORT> <UDP_PORT> <UDP_TARGET_PORT>");
		exit(1);
	}

	int listenfd, connfd, multicastfd;
	pid_t childpid;
	socklen_t chilen;
	struct sockaddr_in cliaddr, servaddr, multicastaddr;
	struct ip_mreq mreq; //struct fuer den multicast
	struct msg_clock msg; //das struct welches als Nachricht verschickt oder empfangen wird.
	struct msg_M msgM; //struct der Multicast Nachrichten.
	struct msg_M_response msgResp; //struct fuer die Antwort der Multicast Nachricht.
	struct data local_data; //struct in dem die lokalen Daten gespeichert werden.
	
	//struct fuer lokale Daten initialisieren
	local_data.timestamp = 0;
	local_data.sequenceNumber = 0;	

	//Daten fuer die ersten Nachrichten initialisieren
	msg.timestamp = local_data.timestamp;
	msgM.sequenceNumberM = local_data.sequenceNumber;

	listenfd = socket(AF_INET, SOCK_STREAM, 0); //das socket fuer den Prozess um auf Verbindungen zu lauschen.

	//struct fuer den Prozess initialisieren
	bzero(&servaddr, sizeof(servaddr));
	servaddr.sin_family = AF_INET;
	servaddr.sin_addr.s_addr = htonl(INADDR_ANY);
	servaddr.sin_port = htons(SERV_PORT);

	if(bind(listenfd, (struct sockaddr *) &servaddr, sizeof(servaddr)) < 0) //Der Port wird an eine Adresse gebunden, wenn ein Fehler auftritt wird das Programm beendet, sonst laeuft es weiter.
	{
		perror("port binding error!\n");
		exit(1);
	}

	if(listen(listenfd, 2) < 0) //gleiche Bedingungen wie bei bind
	{
		perror("port listen failed!\n");
		exit(1);
	}

	printf("Server running on port %i\n", SERV_PORT);

	//multicast client einrichten
	std::thread threadM(run_multicast_client, &multicastaddr, &msgM, multicastfd, &local_data, UDP_PORT, UDP_TARGET_PORT, &msgResp);
	threadM.detach();

	//TCP-Verbindungsaufbau bevor empfangen werden kann
	std::thread threadTC(tcp_client, &local_data, &msg, TARGET_PORT);
	threadTC.detach();


	for(;;) //wenn eine neue Verbindung angenommen wird
	{
		chilen = sizeof(cliaddr);
		connfd = accept(listenfd, (struct sockaddr *) &cliaddr, &chilen);

		//hier steht die logik wenn eine neue Verbindung angenommen wurde
		//close(listenfd);
		printf("es wurde eine neue Verbindung angenommen!\n");
		std::thread threadHM(handle_message, connfd, &msg, &local_data);
		threadHM.detach();
		//close(connfd);
		//exit(0);
	}

	return 0;
}
