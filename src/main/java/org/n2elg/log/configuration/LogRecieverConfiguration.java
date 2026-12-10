package org.n2elg.log.configuration;

import lombok.Data;

@Data
public class LogRecieverConfiguration {
    private int port;
    private int socketBacklog;
    private int socketSendBuffSize;
    private int socketReceiveBuffSize;
    private String dispatcherStrategy;
    private int freeMsgAsyncQueueSize;
    private int logDispatcherQueueSize;
    private int readTimeoutSeconds;
    private boolean tlsEnabled;
    private String tlsCertChainPath;
    private String tlsPrivateKeyPath;
    private String tlsPrivateKeyPassword;
    private String tlsTrustCertChainPath;
    private boolean tlsRequireClientAuth;
}
