package com.ctrip.xpipe.redis.console.controller.api;

import com.ctrip.xpipe.api.network.OfficeNetworkService;
import com.ctrip.xpipe.redis.console.config.ConsoleConfig;
import com.ctrip.xpipe.redis.console.controller.AbstractConsoleController;
import com.ctrip.xpipe.redis.console.model.OfficeNetworkModel;
import com.ctrip.xpipe.spring.AbstractController;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RestController;

/**
 * Exposes the office network segments currently known to the console.
 *
 * @author lilj
 */
@RestController
@RequestMapping(AbstractController.API_PREFIX)
public class OfficeNetworkController extends AbstractConsoleController {

    @Autowired
    private ConsoleConfig consoleConfig;

    @RequestMapping(value = "/office-network", method = RequestMethod.GET)
    public OfficeNetworkModel getOfficeNetwork() {
        return new OfficeNetworkModel(consoleConfig.isApiOfficeNetworkBlockEnable(),
                OfficeNetworkService.DEFAULT.getOfficeNetworkInfo());
    }
}
