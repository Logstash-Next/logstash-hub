package org.n2elg.log.authentication;

public interface AuthenticaionChecker {

    public boolean isEnabled();

    public boolean isExpired();

    public boolean isPermitted(String auth);
}
