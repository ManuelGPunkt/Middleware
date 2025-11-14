#include<stdio.h> 
#include<stdlib.h>
#include<string.h>
#include<arpa/inet.h>
#include<unistd.h>
#include<thread>

#include "messages.h"

using namespace std;

void server(int port)
{
	int sockfd;
	struct sockaddr_in serv, cli;
	socklen_t len = sizeof(serv);
	struct msg_M_response msgResp;

	sockfd = socket(AF_INET, SOCK_DGRAM, 0);

	serv.sin_family = AF_INET;
	serv.sin_addr.s_addr = INADDR_ANY;
	serv.sin_port = htons(port);

	bind(sockfd, (struct sockaddr *) &serv, sizeof(serv));

	while(1)
	{
		ssize_t n = recvfrom(sockfd, &msgResp, sizeof(msgResp), 0, (struct sockaddr *) &cli, &len);
	
		printf("PORT: %i sendet: ", msgResp.port);

		//ACK oder NACK Nachricht ausgeben
		if(msgResp.ack)
		{
			puts("ACK");
		}
		else
		{
			puts("NACK");
		}
	}
}

void client(int port)
{
	int nsockfd;
	struct msg_M nmsg;
	struct sockaddr_in nsaddr, nscli;
	socklen_t nlen = sizeof(nscli);

	nmsg.sequenceNumberM = 0;
	strcpy(nmsg.message, "Multicast Nachricht!");

	nsockfd = socket(AF_INET, SOCK_DGRAM, 0);

	nsaddr.sin_family = AF_INET;
	nsaddr.sin_port = htons(port);
	inet_pton(AF_INET, "localhost", &nsaddr.sin_addr);

	bind(nsockfd, (struct sockaddr *) &nsaddr, sizeof(nsaddr));

	while(1)
	{
		sendto(nsockfd, &nmsg, sizeof(nmsg), 0, (struct sockaddr *) &nsaddr, sizeof(nsaddr));
		sleep(10);
		printf("PORT: %i: Antwort verschickt: sequenzNummer: %lu, Nachricht: %s\n", port, nmsg.sequenceNumberM, nmsg.message);
		nmsg.sequenceNumberM++;
	}
}

int main(int argc, char **argv)
{

	for(int a=2; a<argc; a++)
	{
		thread c(client, atoi(argv[a]));
		c.detach();
	}

	server(atoi(argv[1]));

	return 0;
}
