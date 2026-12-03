package com.ctrip.xpipe.utils;

import org.junit.Assert;
import org.junit.Test;

/**
 * @author lilj
 */
public class IpRangeTest {

    @Test
    public void testIpv4Contains() {
        IpRange range = new IpRange("10.0.196.0", 22);
        Assert.assertTrue(range.contains("10.0.196.0"));
        Assert.assertTrue(range.contains("10.0.197.1"));
        Assert.assertTrue(range.contains("10.0.199.255"));
        Assert.assertFalse(range.contains("10.0.200.0"));
        Assert.assertFalse(range.contains("10.0.195.255"));
        Assert.assertFalse(range.contains("192.168.1.1"));
    }

    @Test
    public void testNonAlignedNetworkAddress() {
        // host bits in the given address are ignored
        IpRange range = new IpRange("10.0.197.77", 22);
        Assert.assertTrue(range.contains("10.0.196.1"));
        Assert.assertFalse(range.contains("10.0.200.1"));
    }

    @Test
    public void testFullAndZeroPrefix() {
        Assert.assertTrue(new IpRange("10.1.2.3", 32).contains("10.1.2.3"));
        Assert.assertFalse(new IpRange("10.1.2.3", 32).contains("10.1.2.4"));
        Assert.assertTrue(new IpRange("0.0.0.0", 0).contains("8.8.8.8"));
    }

    @Test
    public void testIpv6() {
        IpRange range = IpRange.parse("2001:db8::/32");
        Assert.assertTrue(range.contains("2001:db8::1"));
        Assert.assertTrue(range.contains("2001:db8:ffff::1"));
        Assert.assertFalse(range.contains("2001:db9::1"));
        // different address family never matches
        Assert.assertFalse(range.contains("10.0.0.1"));
        Assert.assertFalse(new IpRange("10.0.0.0", 8).contains("::1"));
    }

    @Test
    public void testParse() {
        Assert.assertEquals(new IpRange("10.0.0.0", 8), IpRange.parse(" 10.0.0.0/8 "));
        Assert.assertEquals("10.0.0.0/8", IpRange.parse("10.0.0.1/8").toString());
    }

    @Test
    public void testInvalidInput() {
        Assert.assertFalse(new IpRange("10.0.0.0", 8).contains(null));
        Assert.assertFalse(new IpRange("10.0.0.0", 8).contains("not-an-ip"));
        Assert.assertFalse(new IpRange("10.0.0.0", 8).contains(""));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testPrefixTooLong() {
        new IpRange("10.0.0.0", 33);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testBadCidr() {
        IpRange.parse("10.0.0.0");
    }

    @Test(expected = IllegalArgumentException.class)
    public void testBadIp() {
        new IpRange("10.0.0", 8);
    }
}
