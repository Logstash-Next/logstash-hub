package org.n2elg.log;

public interface MsgDispatcher {

    /**
     * @param message
     * 
     * 
     */
    void transfer(String message, int id);

    void shutdown();
}
