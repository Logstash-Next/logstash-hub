package org.n2elg.log.authentication;

public class DefaultAuthenticationChecker implements AuthenticaionChecker {

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public boolean isExpired() {
        return true;
    }

    @Override
    public boolean isPermitted(String auth) {
        return true;
    }
}